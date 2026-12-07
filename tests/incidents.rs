//! Regression tests for the four production incidents described in README.md.
//!
//! Each test encodes the externally observable guarantee that was broken. They use
//! only the public API, so they describe required behaviour rather than a particular
//! implementation.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use admission::{AcquireError, ClusterConfig, ClusterPool, PoolConfig};

fn pool(clusters: &[(&str, u64)]) -> Arc<ClusterPool> {
    ClusterPool::new(
        PoolConfig::default().group(
            "g",
            clusters
                .iter()
                .map(|(name, max)| ClusterConfig::new(*name, *max))
                .collect(),
        ),
    )
}

/// INC-1: Cap exceeded, then wedged.
///
/// A burst of concurrent acquires must never admit more than `max_running`, and
/// once every permit is dropped the counters must return to zero. In the original
/// code the load/store in `try_increment` lost updates, so the counter undercounted
/// the queries actually admitted and the matching releases drove it below zero.
/// The cluster was then permanently seen as full (`Busy`) until a pod restart.
#[test]
fn inc1_concurrent_burst_never_exceeds_capacity_or_wedges() {
    const MAX: u64 = 4;
    const THREADS: usize = 16;
    const ROUNDS: usize = 300;

    let pool = pool(&[("a", MAX)]);

    let start = Barrier::new(THREADS + 1);
    let attempted = Barrier::new(THREADS + 1);
    let finished = Barrier::new(THREADS + 1);
    let successes = AtomicU64::new(0);

    // Recorded inside the scope and asserted afterwards: panicking while the
    // worker threads are waiting on a barrier would deadlock `thread::scope`.
    let mut admitted_per_round = Vec::with_capacity(ROUNDS);
    let mut running_per_round = Vec::with_capacity(ROUNDS);

    thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                for _ in 0..ROUNDS {
                    start.wait();

                    // Hold the permit until every other caller has attempted its
                    // acquire, so all successful admits are concurrent.
                    let permit = pool.try_acquire("g").ok();
                    if permit.is_some() {
                        successes.fetch_add(1, Ordering::SeqCst);
                    }

                    attempted.wait();
                    finished.wait();
                    drop(permit);
                }
            });
        }

        for _ in 0..ROUNDS {
            successes.store(0, Ordering::SeqCst);
            start.wait();
            attempted.wait();

            admitted_per_round.push(successes.load(Ordering::SeqCst));
            running_per_round.push(pool.running("g", "a").expect("cluster disappeared"));

            finished.wait();
        }
    });

    for (round, admitted) in admitted_per_round.into_iter().enumerate() {
        assert!(
            admitted <= MAX,
            "round {round}: admitted {admitted} concurrent queries, but max_running is {MAX}"
        );
    }
    for (round, running) in running_per_round.into_iter().enumerate() {
        assert!(
            running <= MAX,
            "round {round}: running counter reached {running}, above max_running {MAX}"
        );
    }

    // Every permit was dropped. A leaked/underflowed counter would leave the
    // cluster looking full forever.
    assert_eq!(
        pool.running("g", "a"),
        Some(0),
        "running counter did not return to zero after all permits were dropped"
    );

    let permits: Vec<_> = (0..MAX)
        .map(|_| {
            pool.try_acquire("g")
                .expect("pool is wedged: no capacity available after all permits were dropped")
        })
        .collect();
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));
    drop(permits);
}

/// INC-2: Capacity cut.
///
/// An operator lowers `max_running` below the number of in-flight queries. The
/// original `available()` computed `max - running` with plain subtraction: debug
/// builds panicked, release builds wrapped to a huge "available" value. The
/// over-capacity cluster then won least-loaded selection, failed its increment,
/// and `try_acquire` returned `Busy` without ever trying the idle cluster.
///
/// The pool must keep serving from other clusters with free capacity.
#[test]
fn inc2_capacity_cut_does_not_panic_or_block_idle_clusters() {
    const A_MAX: u64 = 40;
    const B_MAX: u64 = 10;

    let pool = pool(&[("a", A_MAX), ("b", B_MAX)]);

    // Fill the whole group. This gives us exactly A_MAX permits for `a` and
    // B_MAX permits for `b`.
    let mut permits = Vec::new();
    while let Ok(permit) = pool.try_acquire("g") {
        permits.push(permit);
    }
    assert_eq!(permits.len() as u64, A_MAX + B_MAX);

    // Empty `b` again so it becomes an idle cluster with free capacity, while
    // `a` stays full with its original capacity.
    let (b_permits, a_permits): (Vec<_>, Vec<_>) = permits
        .into_iter()
        .partition(|permit| permit.cluster() == "b");
    assert_eq!(b_permits.len() as u64, B_MAX);
    for permit in b_permits {
        permit.release();
    }
    let _a_permits = a_permits;

    assert_eq!(pool.running("g", "a"), Some(A_MAX));
    assert_eq!(pool.running("g", "b"), Some(0));

    // Lower `a`'s cap below its running count, exactly like the incident.
    pool.set_max_running("g", "a", 10);

    // This must not panic (debug overflow) and must not fail while `b` is idle.
    let permit = pool
        .try_acquire("g")
        .expect("Busy even though cluster b has free capacity");
    assert_eq!(permit.cluster(), "b");
    assert_eq!(pool.running("g", "a"), Some(A_MAX));
    assert_eq!(pool.running("g", "b"), Some(1));
}

/// INC-3: Busy with free capacity.
///
/// Selection and reservation were not atomic: callers picked a cluster from a
/// snapshot of `available()`, then incremented it. If the chosen cluster filled
/// in between, `try_acquire` returned `Busy` without retrying the other clusters
/// that still had free slots.
///
/// Here every caller arrives at once and there is exactly one free slot per
/// caller, so a correct admission controller must admit all of them.
#[test]
fn inc3_concurrent_callers_never_get_busy_while_slots_are_free() {
    const CLUSTERS: usize = 16;
    const ROUNDS: usize = 300;

    let configs: Vec<_> = (0..CLUSTERS)
        .map(|i| ClusterConfig::new(format!("c{i}"), 1))
        .collect();
    let pool = ClusterPool::new(PoolConfig::default().group("g", configs));

    let start = Barrier::new(CLUSTERS + 1);
    let attempted = Barrier::new(CLUSTERS + 1);
    let finished = Barrier::new(CLUSTERS + 1);
    let successes = AtomicU64::new(0);

    // Recorded inside the scope and asserted afterwards: panicking while the
    // worker threads are waiting on a barrier would deadlock `thread::scope`.
    let mut admitted_per_round = Vec::with_capacity(ROUNDS);

    thread::scope(|scope| {
        for _ in 0..CLUSTERS {
            scope.spawn(|| {
                for _ in 0..ROUNDS {
                    start.wait();

                    let permit = pool.try_acquire("g").ok();
                    if permit.is_some() {
                        successes.fetch_add(1, Ordering::SeqCst);
                    }

                    attempted.wait();
                    finished.wait();
                    drop(permit);
                }
            });
        }

        for _ in 0..ROUNDS {
            successes.store(0, Ordering::SeqCst);
            start.wait();
            attempted.wait();

            admitted_per_round.push(successes.load(Ordering::SeqCst));

            finished.wait();
        }
    });

    for (round, admitted) in admitted_per_round.into_iter().enumerate() {
        assert_eq!(
            admitted, CLUSTERS as u64,
            "round {round}: only {admitted}/{CLUSTERS} callers were admitted even though \
             every cluster still had one free slot"
        );
    }

    for i in 0..CLUSTERS {
        assert_eq!(pool.running("g", &format!("c{i}")), Some(0));
    }
}

/// INC-4: Slots never recovered.
///
/// A client that times out or disconnects drops its `Permit` without calling
/// `release()`. The original `Permit` had no `Drop` implementation, so the slot
/// leaked permanently and the group stayed at reduced capacity.
///
/// Dropping a permit must be equivalent to releasing it.
#[test]
fn inc4_dropping_a_permit_returns_its_slot() {
    let pool = pool(&[("a", 2)]);

    {
        let _first = pool.try_acquire("g").expect("first slot");
        let _second = pool.try_acquire("g").expect("second slot");
        assert_eq!(pool.running("g", "a"), Some(2));
        assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));
    } // The clients time out/disconnect here; permits are dropped, not released.

    assert_eq!(
        pool.running("g", "a"),
        Some(0),
        "dropping permits leaked their slots"
    );

    let first = pool
        .try_acquire("g")
        .expect("slot leaked after permits were dropped");
    let second = pool
        .try_acquire("g")
        .expect("slot leaked after permits were dropped");
    assert_eq!(pool.running("g", "a"), Some(2));
    first.release();
    second.release();
    assert_eq!(pool.running("g", "a"), Some(0));
}
