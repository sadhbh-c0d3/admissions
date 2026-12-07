# Notes — Admission Control Exercise

## Status

- All public tests pass: `cargo test --no-fail-fast` runs 13 tests
  (`smoke.rs`, `waiting.rs`, and the four incident regressions in `incidents.rs`).
- Final benchmark on this machine: **16.76 / 9.25 / 5.19 Melem/s** at
  1 / 4 / 16 threads (9.3× / 2.1× / 1.8× versus the starter code).
  Run-to-run noise on the laptop is significant.
- INC-1 through INC-4 are fixed. The optional INC-5/INC-6 bonus is not implemented;
  the known defects are documented below rather than claimed as fixed.

---

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | `try_increment` did a non-atomic `load` / compare / `store`, so concurrent acquires lost updates. `decrement` was an unconditional `fetch_sub`, so once releases outnumbered the recorded increments, `running` underflowed to `u64::MAX`. The cluster then looked permanently full. | `inc1_concurrent_burst_never_exceeds_capacity_or_wedges` | Atomic `fetch_update` for acquisition, guarded optimistic decrement, `saturating_sub` for available capacity. |
| INC-2 | `available()` used plain `max_running - running`. Lowering the cap below the in-flight count panicked in debug builds and wrapped to a huge value in release builds. The over-capacity cluster then won least-loaded selection, failed its increment, and the single-shot `try_acquire` returned `Busy` without trying the idle cluster. | `inc2_capacity_cut_does_not_panic_or_block_idle_clusters` | Saturating subtraction; only clusters with `available > 0` are candidates; retry selection after a lost reservation. |
| INC-3 | Selection and reservation were two separate operations. A caller selected a cluster from an availability snapshot, then incremented it. If another thread took that slot first, the caller returned `Busy` without retrying the remaining clusters. | `inc3_concurrent_callers_never_get_busy_while_slots_are_free` | `try_acquire` loops: select a cluster with free capacity, attempt the atomic increment, and retry on failure. `Busy` is returned only when no candidate has free capacity. |
| INC-4 | `Permit` had no `Drop` implementation. A client that timed out or disconnected dropped its permit without calling `release()`, permanently leaking the slot. | `inc4_dropping_a_permit_returns_its_slot` | `Drop for Permit` releases the slot. `release(self)` consumes the permit, so the same drop path is used exactly once. |

### Shared causes

- INC-1 and INC-2 both involve arithmetic around `running` / `available` going outside
  its valid range under concurrency. The fix is to make the counter transitions
  atomic and never perform a plain subtraction that can underflow.
- INC-3 is a TOCTOU bug between “choose” and “reserve”. The per-cluster CAS is the
  real serialization point; selection is only a hint, so a failed CAS must retry.
- INC-4 is an ownership/lifetime bug: a permit must be RAII, not dependent on the
  caller remembering to call `release()`.

All four regression tests were also run against the original `initial` commit:
they fail there, and pass on the current code.

---

## Part 2: Performance

### Setup

- Machine: **MacBook Air M2**, 4 performance + 4 efficiency cores (8 cores total).
- Rust stable, `--release` benchmark profile.
- Benchmark: one `try_acquire` + `release`, with 8 clusters and 20 tenant groups.
  Cluster capacity is deliberately large (`1_000_000`), so this measures admission
  overhead and contention, not capacity exhaustion.
- `Melem/s` means millions of acquire+release operations per second.

### Final results

| Bench | Before | Final | Speedup |
|-------|--------|-------|---------|
| `acquire_release/1`  | 556.73 ns · 1.80 Melem/s | 59.66 ns · 16.76 Melem/s | **9.31×** |
| `acquire_release/4`  | 896.35 ns · 4.46 Melem/s | 432.59 ns · 9.25 Melem/s | **2.07×** |
| `acquire_release/16` | 5.6833 µs · 2.82 Melem/s | 3.0843 µs · 5.19 Melem/s | **1.84×** |

These are the current `rewrite` numbers from `tests_results.txt`. The single-threaded
case is well past the 3× target, but `/4` and `/16` are not: the current design keeps
a per-group `SegQueue` of clusters with free capacity and clones an `Arc<Cluster>` per
operation, whereas the earlier scan-based versions reached 8.13 Melem/s at `/16`
(2.9×). The queue removes the scan from the fast path and wins at low concurrency, but
its shared-queue CAS traffic costs throughput at 16 threads. Run-to-run variation on
the laptop is significant; raw output is in `tests_results.txt`.

### Experiment history

Throughput in Melem/s:

| Version | /1 | /4 | /16 | Main change |
|---------|----|----|-----|-------------|
| Before | 1.80 | 4.46 | 2.82 | `RwLock` around the group map, `Mutex` around admissions, non-atomic counters |
| After.1 | 4.95 | 3.16 | 1.05 | Group abstraction; split clusters into `available` / `busy`; group write lock; wait group; `Permit::drop` |
| After.2 | 7.43 | 4.69 | 0.99 | Moved `admissions` from the pool into each group |
| After.3 | 6.78 | 3.33 | 0.93 | Per-group `RwLock`; `groups` moved to `ArcSwap` for reload |
| After.4 | 7.85 | 3.46 | 1.03 | Moved the `RwLock` inside `ClusterGroup` |
| After.5 | 8.15 | 20.84 | 22.38 | Removed the lock; returned to one `Vec` and an O(n) scan. This build failed `no_lost_wakeups_under_load` |
| After.6 | 8.00 | 6.54 | 6.87 | Atomic `try_increment`; guarded `try_decrement`; fixed accounting |
| After.7 | 7.92 | 6.40 | 6.91 | Cleanup |
| After.8 | 8.25 | 6.57 | 7.15 | `reload` identity preservation and small counter tweaks |
| After.9 | 8.17 | 6.53 | 8.13 | Incident fixes: filter candidates by free capacity and retry on a lost CAS |
| Rewrite (queue) | 16.76 | 9.25 | 5.19 | Per-cluster atomics; `available` `SegQueue` holding only clusters with free capacity; no group lock on the hot path |

After.5's `/4` and `/16` numbers are anomalously high and were not reproduced. That
build also failed the lost-wakeup test, so I treat After.6 as the first correct
lock-free version and After.6+ as the meaningful comparison.

### What helped, and what didn't

- **Keeping one `Vec` and scanning it (After.5) was the big win.** The scan is local
  CPU work. The alternative structures moved cluster state between collections on
  every admission, which required a lock and serialized the hot path.
- **The “smarter” data structures were slower.** Partitioning into available/busy
  clusters, per-group locks, and lock-per-group all added mutable shared state. Under
  16 threads the lock cost dominated the O(n) scan cost. This is the main lesson:
  a theoretically better data structure loses if it needs a lock on every operation.
- **The queue rewrite changes that trade-off.** Removing the group lock and keeping a
  lock-free `SegQueue` of clusters with free capacity raised `/1` (8.17 → 16.76) and
  `/4` (6.53 → 9.25), but `/16` fell from 8.13 to 5.19 Melem/s. At high thread counts
  the shared queue's CAS traffic costs more than the scan it replaced, so the scan is
  still the better choice for the 16-thread target on this machine.
- **Atomic accounting (After.6) costs a little but is mandatory.** `fetch_update`
  makes cap enforcement linearizable; the guarded decrement prevents underflow.
- **Moving `admissions` into each group** removed the global `Mutex` from every
  acquire. `/1` and `/4` improved; `/16` was slightly worse and is within the
  noise/regression caused by the still-present group locking.
- **`ArcSwap` helps reads, but is not free.** `load_full()` clones an `Arc` per call;
  it is still cheaper than the previous `RwLock`, and it supports lock-free config
  reloads. A future optimization is to use `ArcSwap::load()` guards on the hot path
  instead of `load_full()`.
- **The incident fixes are correctness changes, not performance work.** The retry
  loop only runs when a CAS is lost; the common path is still one scan plus one CAS.

### Selection policy, and why

`try_acquire` chooses the cluster with the most free capacity among clusters that
currently have capacity, then attempts an atomic increment. On a lost CAS it rescans
and retries; `Busy` is returned only when no cluster has free capacity.

This is “roughly least-loaded”, not a perfect global minimum. That is deliberate:

- The scan is O(n) over a small vector, with no shared writes.
- The only shared write is the per-cluster CAS, so contention is per cluster rather
  than per group.
- A heap or shared “least-loaded index” would need mutation and synchronization on
  every acquire and release.

Tie-breaking currently returns the last maximum (`max_by_key`). Under equal load that
can herd callers onto the same cluster; the retry loop keeps it correct, but rotating
the scan start per thread could reduce retry traffic if profiling ever shows it.

### Dependency note

Added `arc-swap = "1.9.5"` and justified it: the group map is read on every query and
rebuilt only on reload. `ArcSwap` gives lock-free reads with RCU-style replacement;
an `RwLock` here was measurably worse under contention. Tokio was already a
dependency and is used for `Notify` and timers.

---

## Part 3: Waiting for a slot

`acquire_timeout(group, wait)` is implemented as an optimistic fast path plus a
waiter queue:

1. Try `try_acquire` immediately. If it succeeds, return; if the group is unknown,
   return `UnknownGroup` without waiting.
2. Otherwise obtain the group’s wait group and register a waiter with an RAII guard.
   The guard increments the waiting counter on creation and decrements it on drop.
3. Loop with `tokio::select!` between:
   - `sleep_until(deadline)` → `Timeout`
   - `Notify::notified()` → retry `try_acquire`; stay queued if still `Busy`.
4. `release` calls `notify_one()` after decrementing the slot.

Guarantees:

| Guarantee | Mechanism | Test |
|-----------|-----------|------|
| Free slot returns immediately | Fast path before queueing | `free_slot_is_returned_immediately` |
| Unknown group does not wait | Fast failure before queueing | `unknown_group_fails_without_waiting` |
| Waiter wakes promptly when a slot is released | `Notify::notify_one` on release | `waiter_gets_the_slot_when_it_is_released` |
| Wait expires with `Timeout` | Absolute `sleep_until` deadline | `waiter_times_out` |
| Dropped waiter leaves the queue | `Drop` on the waiter guard | `cancelled_waiter_leaves_the_queue` |
| No lost wakeups under load | Tokio `Notify` permit semantics plus retry loop | `no_lost_wakeups_under_load` |
| `queued()` reports current waiters | Atomic waiting counter | Covered by the tests above |

Design notes:

- The deadline is absolute, so spurious notifications do not extend the total wait.
- The guard makes cancellation correct even when the future is dropped, not just
  when it returns `Timeout`.
- `queued` returns `0` for an unknown group rather than an error. This matches the
  current public API; if callers need to distinguish “no waiters” from “no group”,
  that should be a separate API decision.
- `release` notifies one waiter. Tokio `Notify` stores one permit when nobody is
  waiting, which prevents a release from being lost between the fast-path check and
  the `notified()` wait.

All six tests in `tests/waiting.rs` pass.

---

## Part 4: Global admission across 6 pods

With six gateway pods, a per-pod counter allows up to `6 × max_running` queries.
I would enforce the cap with **leases**, not a distributed counter on the hot path.

### Design

- Each cluster has a small lease broker (the existing control plane, or a
  Raft/etcd-backed service) that owns the authoritative capacity for that cluster.
- A pod asks for a **block of slots** for a cluster, e.g. 10% of `max_running`, and
  receives a lease with a TTL and a generation/fencing token.
- The broker's invariant is: `sum(active leases) + safety_margin <= max_running`.
- The pod admits queries locally against its leased slots with the same lock-free
  CAS used today. It renews leases in the background at roughly one third of the
  TTL and returns unused slots on graceful shutdown.
- Lease size adapts to observed demand: small for lightly used clusters, larger for
  busy ones, so the broker is not contacted per query.

### Hot-path cost

The per-query path is unchanged: one local scan and one CAS. There is no network
call and no distributed lock in `try_acquire`. The cost moves to an amortized
background renewal: one lease operation per block per TTL, not per query. The trade
is coarser allocation: a pod can hold unused capacity that another pod cannot use
until the lease is returned or expires.

### Pod death

The dead pod's leases expire after their TTL, after which the broker can reissue the
capacity. Until expiry, that capacity is unavailable (temporary under-utilisation,
never over-subscription at the lease level). The important caveat is orphaned engine
queries: if the pod dies after forwarding queries, the engine may still be running
them. Either the TTL must be at least the maximum query lifetime, or reissue must be
gated on the engine's reported running count / query cleanup. Without that, the
lease broker can hand out capacity for work that is still executing.

### Network partition

Safety first, fail closed for new capacity:

- Existing leases remain usable until they expire, so a pod can keep serving from
  its current block during a short partition.
- If it cannot renew and exhausts its lease, it stops admitting to that cluster and
  routes to other clusters where it still has capacity, or queues/returns `Busy`.
- The broker requires quorum to issue or renew leases. An isolated old leader cannot
  issue new leases; generation/fencing tokens prevent two leaders from double-issuing.
- The cost is reduced availability during a partition. If that is unacceptable, a
  deliberately bounded overcommit budget can be configured, but it must be explicit
  and reconciled, not accidental.

### What I would deliberately not build

- A per-query distributed counter or distributed lock (Redis `INCR`/`DECR`, etcd
  transaction per acquire): the latency and contention would dwarf the local
  admission cost.
- A globally consistent “exact running count” on the hot path. Lease-based capacity
  is approximate by design and only needs to be safe.
- A gossip protocol trying to maintain exact counts across pods; partitions make
  “exact” impossible without giving up availability.
- A full cross-pod query scheduler. The gateway should still admit locally and let
  the engines do their own queueing/priority management.

---

## Bonus: INC-5 and INC-6 (not attempted)

The optional bonus was not implemented. The current code still has the original
limitations in `reconcile` and `reload`:

- **`reconcile`** fetches the engine count asynchronously and then does an absolute
  `running.store(target)`. Any acquire or release between the fetch and the store is
  overwritten. A slow or stale fetch can therefore make the counter less accurate,
  not more. A correct version needs an epoch/version check (or a CAS around the
  observed value), or should apply a delta with `fetch_update` rather than an
  absolute store after an `await`.
- **`reload`** preserves identity for clusters that remain in the same group, which
  fixes the original “reset every counter to zero” behaviour for those clusters.
  It is still incomplete: replacing the new `ClusterState` with the old one discards
  a changed `max_running` from the new config; a removed cluster is forgotten and
  loses its counter; a removed-then-re-added cluster starts at zero while old queries
  may still be running; and a permit released after its cluster/group is removed can
  panic in `Permit::drop` because `release` expects the group and cluster to exist.
  A proper design keeps per-cluster state keyed by `(group, name)` across configs,
  applies new limits while preserving `running`, drains removed clusters, and swaps
  the group version atomically.

---

## Before shipping, I would still want

- A `loom` model or deterministic interleaving test for `try_acquire` / retry /
  `try_decrement`, plus the release-notify/cancel race in `acquire_timeout`.
- Non-panicking `Permit` drop: a released permit for a removed/reloaded group should
  be logged/counted, not `expect`-panic inside a destructor.
- Correct `reload` semantics for changed limits, removed clusters, and re-added
  clusters; in-flight permits must keep working across a reload.
- Incremental `reconcile` using CAS/epochs instead of an absolute store after an
  `await`, with tests for concurrent acquires during a slow fetch.
- Metrics for `running`, `queued`, CAS retries, admission latency, and
  engine-vs-gateway drift. The retry loop is only free when contention is low; the
  retry count is the signal to watch.
- If retry traffic is material, spread equal-availability choices with a thread-local
  rotating scan start instead of always taking the last maximum.
- A clearer `queued()` contract for unknown groups, and a decision on fair FIFO
  wakeups versus the current `notify_one` thundering-herd behaviour.
- Re-run the benchmark several times on the actual 16-core gateway hardware; the
  3× target is borderline on this laptop and the measurements are noisy.
- The global lease design from Part 4, including fencing, TTL sizing, and orphaned
  query handling, before scaling past one pod.
