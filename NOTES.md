# Notes — Admission Control Exercise

## Status

- All public tests pass: `cargo test --no-fail-fast` runs 24 tests
  (`smoke.rs`, `waiting.rs`, the four incident regressions in `incidents.rs`, and the
  eleven ring-buffer tests in `ringb.rs`).
- Current hot path: a per-group `SoftRingBStream<Arc<Cluster>, 256>` (`available`,
  clusters with more than 50% of capacity free) and an unbounded
  `SegQueue<Arc<Cluster>>` (`ready`, the rest) — plus per-cluster `AtomicU64`
  counters (`running`, `max_running`, `admissions`). `try_acquire` and `release`
  take no locks.
- Final benchmark on this machine: **16.63 / 9.01 / 5.05 Melem/s** at
  1 / 4 / 16 threads (9.2× / 2.0× / 1.8× versus the starter code). That run used
  the earlier `ArrayQueue` queues; the current ring-buffer build has not been
  re-benchmarked. Run-to-run noise on the laptop is significant.
- INC-1 through INC-4 are fixed. INC-5 (`reconcile`) is not fixed. INC-6
  (`reload`) is improved for clusters that keep their identity, but in-flight
  permits and removed/re-added clusters are not fully handled.

---

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | `try_increment` did a non-atomic `load` / compare / `store`, so concurrent acquires lost updates. `decrement` was an unconditional `fetch_sub`, so once releases outnumbered the recorded increments, `running` underflowed to `u64::MAX`. The cluster then looked permanently full. | `inc1_concurrent_burst_never_exceeds_capacity_or_wedges` | Atomic `fetch_update` for acquisition, guarded optimistic decrement, and `saturating_sub` for capacity checks. |
| INC-2 | `available()` used plain `max_running - running`. Lowering the cap below the in-flight count panicked in debug builds and wrapped to a huge value in release builds. The over-capacity cluster then looked available, failed its increment, and the single-shot `try_acquire` returned `Busy` without trying the idle cluster. | `inc2_capacity_cut_does_not_panic_or_block_idle_clusters` | Saturating subtraction; only clusters with free capacity enter the `available` / `ready` queues; a stale queue entry for a full cluster is dropped and the next entry is tried. |
| INC-3 | Selection and reservation were two separate operations. A caller selected a cluster from an availability snapshot, then incremented it. If another thread took that slot first, the caller returned `Busy` without retrying the remaining clusters. | `inc3_concurrent_callers_never_get_busy_while_slots_are_free` | The queues are only hints. `try_acquire` pops a cluster and attempts the atomic reservation; on failure it drops the stale entry and tries the next one. It rotates through `ready` when `available` is empty, and scans all clusters when both queues are empty, so `Busy` is returned only when no cluster has free capacity. |
| INC-4 | `Permit` had no `Drop` implementation. A client that timed out or disconnected dropped its permit without calling `release()`, permanently leaking the slot. | `inc4_dropping_a_permit_returns_its_slot` | `Drop for Permit` releases the slot. `release(self)` consumes the permit, so the same drop path is used exactly once. |

### Shared causes

- INC-1 and INC-2 both involve arithmetic around `running` / `available` going
  outside its valid range under concurrency. The fix is to make the counter
  transitions atomic and never perform a plain subtraction that can underflow.
- INC-3 is a TOCTOU bug between “choose” and “reserve”. The per-cluster
  `fetch_update` is the real serialization point; queue membership is only a
  hint, so a failed reservation must retry. Rotating through `ready` and scanning
  when both queues are empty close the remaining window where the only entry is
  in flight between `pop` and re-push.
- INC-4 is an ownership/lifetime bug: a permit must be RAII, not dependent on the
  caller remembering to call `release()`.

All four regression tests were also run against the original `initial` commit:
they fail there, and pass on the current code.

---

## Part 2: Performance

### Setup

- Machine: **MacBook Air M2**, 4 performance + 4 efficiency cores (8 cores total).
  The benchmark runs 1, 4, 8, and 16 thread cases; 8 is the parallel limit and 16
  is oversubscribed.
- Rust stable, `--release` benchmark profile.
- Benchmark: one `try_acquire` + `release`, with 8 clusters and 20 tenant groups.
  Cluster capacity is deliberately large (`1_000_000`), so this measures admission
  overhead and contention, not capacity exhaustion.
- `Melem/s` means millions of acquire+release operations per second.

### Final results

| Bench | Before | Final | Speedup |
|-------|--------|-------|---------|
| `acquire_release/1`  | 556.73 ns · 1.80 Melem/s | 60.12 ns · 16.63 Melem/s | **9.26×** |
| `acquire_release/4`  | 896.35 ns · 4.46 Melem/s | 443.82 ns · 9.01 Melem/s | **2.02×** |
| `acquire_release/16` | 5.6833 µs · 2.82 Melem/s | 3.1695 µs · 5.05 Melem/s | **1.79×** |

These are the current two-queue `ArrayQueue` numbers from a local `cargo bench` run.
`tests_results.txt` still contains the earlier single-queue `SegQueue` run
(16.76 / 9.25 / 5.19). The single-threaded case is well past the 3× target, but `/4`
and `/16` are not: the queue type barely matters (SegQueue vs ArrayQueue is within
noise), but the pop+push traffic is a large share of the remaining time, along with
the per-operation atomic accounting, `ArcSwap` lookup, and `Arc` cloning. The earlier
scan-based versions reached 8.13 Melem/s at `/16` (2.9×). Run-to-run variation on the
laptop is significant.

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
| Rewrite w/ SegQueue + parking_lot::RwLock | 15.75 | 8.95 | 4.64 | Per-group `available` queue; per-cluster `parking_lot::RwLock`; `try_acquire` pops the queue instead of scanning |
| Rewrite w/ SegQueue + AtomicU64 | 16.76 | 9.25 | 5.19 | Per-cluster atomics; `available` `SegQueue` holding only clusters with free capacity; no group lock on the hot path |
| Rewrite w/ two SegQueues | 15.20 | 8.77 | 5.16 | `available` (>50% capacity free) and `ready` (≤50% free) queues; `try_acquire` pops `available`, else rotates `ready` |
| Rewrite w/ two ArrayQueues | 16.63 | 9.01 | 5.05 | Same two-band policy; fixed-capacity `ArrayQueue`s (4× cluster count) instead of `SegQueue`s |

After.5's `/4` and `/16` numbers are anomalously high and were not reproduced. That
build also failed the lost-wakeup test, so I treat After.6 as the first correct
lock-free version and After.6+ as the meaningful comparison.

### What helped, and what didn't

- **Keeping one `Vec` and scanning it (After.5) was the big win over the locked
  versions.** The scan is local CPU work. The alternative structures moved cluster
  state between collections on every admission, which required a lock and serialized
  the hot path.
- **The “smarter” locked data structures were slower.** Partitioning into
  available/busy clusters, per-group locks, and lock-per-group all added mutable
  shared state. Under 16 threads the lock cost dominated the O(n) scan cost. This is
  the main lesson: a theoretically better data structure loses if it needs a lock on
  every operation.
- **The queue rewrite changes that trade-off.** Moving from the scan to a per-group
  `SegQueue` plus a per-cluster `RwLock` raised `/1` (8.17 → 15.75) and `/4`
  (6.53 → 8.95), but `/16` fell from 8.13 to 4.64 Melem/s. Replacing the `RwLock` with
  atomics improved the queue results across the board to 16.76 / 9.25 / 5.19. Splitting
  that queue into `available` and `ready` measured 15.20 / 8.77 / 5.16, and switching
  those to fixed-capacity `ArrayQueue`s measured 16.63 / 9.01 / 5.05 — both within
  noise. The queue *implementation* is not the ceiling: under the same shared-queue
  contention, `ArrayQueue` and `SegQueue` both do ~8 Mops/s of pop+push at 8 threads.
  But the pop+push *traffic* is about half of the acquire+release path, alongside the
  per-cluster atomics and the `ArcSwap`/`Arc` work. See “Where the time goes”.
- **Atomic accounting (After.6) costs a little but is mandatory.** `fetch_update`
  makes cap enforcement linearizable; the guarded decrement prevents underflow.
- **Moving `admissions` into each group** removed the global `Mutex` from every
  acquire. `/1` and `/4` improved; `/16` was slightly worse and is within the
  noise/regression caused by the still-present group locking.
- **`ArcSwap` keeps group lookup off the `RwLock` path.** `load_full()` costs one
  atomic refcount increment per call; reload swaps the map with RCU.
- **The incident fixes are correctness changes, not performance work.** The retry
  loop only runs when a reservation is lost or a stale queue entry is found; the
  common path is still one queue pop plus one atomic increment.

### Where the time goes

`cargo run --release --features profile --example profile` runs an instrumented
build. The counters are thread-local and flushed when a thread exits, so a shared
atomic RMW is not added to every measurement; the `profile` feature is off by
default, so normal builds have no `Instant::now()` on the hot path. Hot-path run:
8 threads, 3 s, the same pool as the benchmark. Times are CPU time per acquire,
summed across threads, so they include contention effects.

| Component | CPU time per acquire |
|-----------|----------------------|
| `available`/`ready` pop | ~379 ns |
| `enqueue_by_capacity` push | ~306 ns |
| `ArcSwap` map load | ~145 ns |
| `Cluster::try_admit` (`fetch_update`) | ~90 ns |
| `notify_one` when no waiters (waiter queue pop) | ~82 ns |
| `Cluster::try_release` (`fetch_sub`) | ~66 ns |

The queue pop+push pair (~685 ns) is the largest component. A raw microbenchmark of
one shared queue with the same 8-thread pop+push pattern gets ~8.0 Mops/s for
`ArrayQueue` and ~8.1–8.6 Mops/s for `SegQueue`; the full path does ~4.1 Melem/s.
So the queue *type* is irrelevant — the two are within noise — but the per-admission
pop+push traffic is roughly half of the critical path. The other half is the atomics,
`ArcSwap`, and `Arc` work.

Waiter path, 2 s, one slot, 48 tasks:

| Component | Per operation |
|-----------|---------------|
| `Notify::notify_one` signal (inside `notify_one`) | ~53 ns |
| waiter queue pop in `notify_one` | ~69 ns |
| waiter queue push | ~72 ns |
| waiter registration | ~60 ns |
| recheck after wakeup (`try_acquire`) | ~468 ns |

The notify call itself is cheap; most of the wakeup cost is the full `try_acquire`
retry that follows it. `select wait` is wall-clock blocked time, not CPU time, so it
is reported separately rather than added to the totals.

An earlier version of these notes claimed the queue was not on the critical path.
That came from a microbenchmark that did not use one shared queue under the same
contention. The measurement above is the one that matches the benchmark workload.
The obvious next lever is to avoid the pop+push on the common path for clusters that
stay in the high-capacity band (for example a stable snapshot plus a round-robin
cursor, with the queue used only for the low-capacity band), or to shard the queue.

### Admission policy, and why

`try_acquire` first pops the next cluster from `available` (more than 50% of
capacity free) and attempts `Cluster::try_admit`, a `fetch_update` on `running`
bounded by `max_running`. If `available` is empty, it rotates through `ready`
(at most 50% free, but not full): pop one, attempt admission, reclassify it, and
continue until one admits or `ready` is empty.

After every admission, the 50% rule chooses where the cluster goes back:

- capacity `> max_running / 2` → tail of `available`;
- capacity `> 0` and `<= max_running / 2` → tail of `ready`;
- capacity `0` → not queued.

`release` re-queues the cluster on the full → not-full transition
(`running_before == max_running`) using the same rule. It deliberately does not push
on every release: a cluster that was not full should already be in one of the queues,
and pushing again would accumulate duplicates. `set_max_running` re-queues a full
cluster when its capacity is raised.

Queue invariants and failure handling:

- Entries can be stale after a capacity cut or reload. `try_admit` refuses a full
  cluster, and the caller drops the entry and tries the next one.
- Both queues can transiently be empty while a thread has popped the last entry and
  is about to re-push it. The scan of `clusters` when both queues are empty preserves
  INC-3: `Busy` is returned only when no cluster has capacity.
- A full cluster is never intentionally queued, so the queues contain only clusters
  that can currently serve.

This is FIFO round-robin within two capacity bands, not strict least-loaded. That is
deliberate: each pop is O(1), and the branch is local integer arithmetic. The two
queues favour high-capacity clusters first while still rotating through the low-
capacity ones.

The queues are `ArrayQueue`s because the number of clusters is known at construction.
In steady state there is at most one entry per cluster, so `clusters.len()` is the
exact bound; the empty-queue scan can briefly enqueue a cluster twice under heavy
contention, so each queue is sized at 4× the cluster count as headroom.
`ArrayQueue::push` returns the value if that headroom is ever exceeded; the push is
dropped and the scan path still finds the cluster. Waiters keep using a `SegQueue`
because the number of concurrent waiters is unbounded.

I sized the queues by measurement. Exact `clusters.len()` capacity (the steady-state
bound) regressed `/16` to ~4.5 Melem/s because the scan fallback overflowed it.
Adding a per-cluster `queued: AtomicBool` to make exact capacity safe measured
~15.56 / 8.56 / 4.50: the extra atomic landed on the same hot cache line as
`running`, so it cost more than it saved. The 4× headroom avoids both without adding
a per-operation atomic.

The benchmark shows `ArrayQueue` at 16.63 / 9.01 / 5.05 versus 16.76 / 9.25 / 5.19 for
the single `SegQueue` and 15.20 / 8.77 / 5.16 for the two-`SegQueue` split — all within
noise. The queue type is not the problem; the pop+push traffic and the per-cluster
atomics are. If queue traffic becomes the main target, avoid re-queueing clusters that
stay in the high-capacity band, or shard the queue; both are larger changes than
swapping the queue implementation.

### Dependency note

- `arc-swap`: the group map is read on every query and replaced only on reload.
  `load_full()` costs one atomic refcount increment; reload uses RCU and readers do
  not take an `RwLock`.
- `crossbeam`: `ArrayQueue` provides the fixed-capacity MPMC queues used for the
  per-group `available` / `ready` lists; `SegQueue` holds waiters (unbounded).
- `tokio`: `Notify` and timers for `acquire_timeout`.
- `parking_lot` was used by the `SegQueue` + `RwLock` variant but is no longer a
  dependency.

---

## Part 3: Waiting for a slot

`acquire_timeout(group, wait)` is an optimistic fast path plus a per-group waiter
queue:

1. Try `try_acquire` immediately. If it succeeds, return; if the group is unknown,
   return `UnknownGroup` without waiting.
2. Obtain the group’s `ClusterGroupAwaiter`. Create a per-call `Waiter` with its own
   `Notify` and atomic state (`WAITING` / `NOTIFIED` / `CANCELLED` / `DONE`), and
   register an RAII guard that maintains the waiting counter.
3. Push the waiter onto the group’s waiter `SegQueue` and create `notified()` *before*
   checking capacity, so a release between the check and the wait cannot be lost.
4. Loop:
   - Retry `try_acquire`; return on success.
   - `tokio::select!` between an absolute `sleep_until(deadline)` and `notified()`.
5. `release` calls `notify_one()`, which pops waiters until it finds one still in
   `WAITING` and notifies it. Cancelled or already-notified waiters are skipped.
6. If the future is dropped or times out while it was `NOTIFIED`, the guard passes
   the wakeup on to the next waiter instead of swallowing it.

Guarantees:

| Guarantee | Mechanism | Test |
|-----------|-----------|------|
| Free slot returns immediately | Fast path before queueing | `free_slot_is_returned_immediately` |
| Unknown group does not wait | Fast failure before queueing | `unknown_group_fails_without_waiting` |
| Waiter wakes promptly when a slot is released | Per-waiter `Notify`, `release` pops one waiter | `waiter_gets_the_slot_when_it_is_released` |
| Wait expires with `Timeout` | Absolute `sleep_until` deadline | `waiter_times_out` |
| Dropped waiter leaves the queue | Waiter state plus RAII guard `Drop` | `cancelled_waiter_leaves_the_queue` |
| No lost wakeups under load | Register before checking capacity; `NOTIFIED` handoff on cancel | `no_lost_wakeups_under_load` |
| `queued()` reports current waiters | Atomic waiting counter | Covered by the tests above |

Design notes:

- Each waiter has its own `Notify`, so a cancelled or timed-out waiter can be skipped
  precisely instead of consuming another task’s wakeup.
- Queue entries can be stale; `notify_one` skips anything not in `WAITING`.
- The deadline is absolute, so spurious notifications do not extend the total wait.
- The guard makes cancellation correct even when the future is dropped, not just
  when it returns `Timeout`.
- `queued` returns `0` for an unknown group rather than an error. This matches the
  current public API; if callers need to distinguish “no waiters” from “no group”,
  that should be a separate API decision.
- `release` notifies one waiter. If no waiter is queued, the notification is simply
  dropped; the release already re-queued the cluster, so the next caller takes the
  fast path.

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

The per-query path is unchanged: one local queue pop and one CAS. There is no network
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

## Bonus: INC-5 and INC-6

INC-5 (`reconcile`) is not fixed. INC-6 (`reload`) is improved but not complete.

### INC-5: reconcile

`reconcile` awaits `fetch()` and then calls `running.swap(target, SeqCst)`. Any
acquire or release between the `await` and the swap is overwritten, so a slow or
stale fetch can make the counter less accurate. A correct version needs an
epoch/version check or a CAS around the value observed at fetch time, or it should
apply a signed delta with `fetch_update` rather than an absolute store after an
`await`.

### INC-6: reload

`reload` rebuilds the group map with `ArcSwap::rcu` and reuses `Arc<Cluster>`
identities for clusters that keep their name within the same group. That preserves
`running`, `admissions`, and in-flight permits for those clusters, and it applies the
new `max_running` with `store`. It also reuses the group’s `awaiter`, so waiters are
not stranded.

Remaining gaps:

- A `Permit` stores the `Arc<ClusterGroup>` it was acquired from. After a reload, its
  `release` decrements the shared cluster counter but pushes the cluster into the
  *old* group’s `available` / `ready` queues. The new group’s queues do not learn about
  the freed slot. Correctness is saved by the empty-queue scan, but the cluster can be
  under-utilised while the new queues are non-empty.
- A cluster removed from the config is forgotten by the pool; a removed then re-added
  cluster starts at zero even though old queries may still be running.
- There is no drain/fencing step for removed clusters.

A proper design keeps per-cluster state keyed by `(group, name)` across configs,
resolves the current group at release time (or stores a stable per-cluster handle),
applies new limits while preserving `running`, and drains removed clusters before
dropping their state.

---

## RingB ring buffer

`RingB` is a Rust port of `ntringb.h`: the synchronous begin/commit calls and the
polling (coroutine-style) variants. The ring types live in `src/ringb.rs`;
`SoftRingBStream` and its parking waiters live in `src/softringb.rs`. `lib.rs`
re-exports the public ring types.

- `RingB<N>` holds four `AtomicIsize` sequence numbers (`next_write_pos`,
  `last_write_pos`, `next_read_pos`, `last_read_pos`) in a `repr(C)` struct that is
  cache-line aligned on supported targets.
- `RingBWritePos` / `RingBReadPos` are per-thread cursors: a raw pointer to the
  shared `RingB` plus a `current_*_pos`. Positions start at `-1`, and the slot is
  `current_pos & (N - 1)`, so `N` must be a power of two.
- A producer reserves with `next_write_pos.fetch_add(1, Release)`, waits until
  `last_read_pos` leaves it at least one slot, writes the value, then advances
  `last_write_pos` with a `Release` CAS. The consumer side is symmetric via
  `next_read_pos` and `last_read_pos`. The atomic orderings are unchanged from
  the C version.
- The polling API mirrors the header: `poll_begin_write` / `poll_begin_read`
  reserve a position without waiting, `poll_write_ready` / `poll_read_ready`
  report whether that slot can be used, and `poll_commit_write` /
  `poll_commit_read` attempt the ordering CAS once and return `false` when an
  earlier handle still has to commit. Callers poll until ready instead of
  blocking.
- `RingBStream<T, N>` owns the shared `Arc<RingBStreamData<T, N>>` (the ring plus a
  `[Option<T>; N]` slot array). `reader()` and `writer()` create thread-local
  handles that borrow the stream. `push` and `pop` take `&mut self` because each
  handle owns its single cursor. Blocking `push` / `pop` are built from the poll
  protocol: reserve, spin/sleep until ready, access the slot, then commit.
  `RingBStream` is `Clone + Send + Sync`; the reader/writer handles are
  deliberately neither `Send` nor `Sync`, so they are created and used on one
  thread.
- `SoftRingBStream<T, N>` wraps a `RingBStream` with a synchronous parking wait.
  After a few readiness polls, a blocked reader or writer pushes
  `thread::current()` into `awaiting_read` / `awaiting_write` and parks with a
  short timeout. A commit wakes one registered waiter when the corresponding
  `awaiting_*_count` is above `SOFT_MAX_RINGB_WAITING_*` (both currently `0`, i.e.
  wake as soon as anyone waits). The timeout means a missed notification only
  costs one short sleep, not a stuck thread.
- `try_push` / `try_pop` reserve a slot with a CAS and return immediately when the
  ring is full or empty. The admission queues use these: a blocking `pop` on an
  empty queue, or `push` on a full one, would stall the admission path. Blocking
  `push` / `pop` exist on `RingBStream` / `SoftRingBStream` for general use.
- Slots are `Option<T>`. `pop` takes the value out and leaves `None`, so the buffer
  no longer uses `transmute_copy` and is sound for non-`Copy` types such as
  `Arc<Cluster>`. `T: Default` is no longer required.

The admission controller uses `SoftRingBStream` for `available`. `ready` is back
to an unbounded `SegQueue`: a full `available` ring overflows into it instead of
dropping the cluster, and its `pop` is always non-blocking.

`tests/ringb.rs` covers push/pop, a non-`Copy` `String` round trip, `try_pop` on an
empty ring, `try_push` at capacity, the polling protocol (reserve, readiness,
commit, and out-of-order commit retry), the `SoftRingBStream` blocking
push/pop notifications, and SPSC (1+1), SPMC (1+4), MPSC (4+1), and
MPMC (4+4) runs at full speed (no barriers). Each producer
writes distinct items, every item is consumed exactly once, and the test asserts the
consumed set is complete. Every push/pop is timed; summary `min` / `p5` / `median` /
`p95` / `max` stats always print, and the individual per-iteration timings print
under the `print-timings` feature.

---

## Before shipping, I would still want

- A `loom` model or deterministic interleaving test for `try_admit` / `try_release`,
  the queue transitions, and the release-notify/cancel race in `acquire_timeout`.
- Reload correctness: release into the current group rather than the group the
  permit was acquired from, and handle removed/re-added clusters without losing
  capacity or counting old queries against new state.
- Incremental `reconcile` using CAS/epochs instead of an absolute store after an
  `await`, with tests for concurrent acquires during a slow fetch.
- Metrics for `running`, `queued`, stale queue entries, empty-queue fallback scans,
  CAS retries, admission latency, and engine-vs-gateway drift. The retry loop is
  only free when contention is low; the retry count is the signal to watch.
- A decision on high-thread-count throughput: the queue is not the limiting factor
  (a raw `SegQueue` pop+push is roughly 4× the achieved rate), so the next levers are
  the per-cluster atomic accounting and the `ArcSwap`/`Arc` traffic, or revisiting the
  scan, which still wins at 16 threads on this laptop.
- A clearer `queued()` contract for unknown groups, and a decision on fair FIFO
  wakeups versus the current `notify_one` behaviour.
- Re-run the benchmark several times on the actual 16-core gateway hardware; the
  3× target is not met at 4 and 16 threads on this laptop and the measurements are
  noisy.
- The global lease design from Part 4, including fencing, TTL sizing, and orphaned
  query handling, before scaling past one pod.
