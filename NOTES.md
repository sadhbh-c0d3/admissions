# Notes

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | | | |
| INC-2 | | | |
| INC-3 | | | |
| INC-4 | | | |

## Part 2: Performance

Machine (CPU and core count): MacBook Air M2 (4 Efficiency + 4 Performance CPU cores)

| Bench | Before | After.1 | After.2 |
|-------|--------|---------|---------|
| acquire_release/1  | 556.73ns 1.7962Melem/s | 201.92 ns 4.9524 Melem/s | 134.60 ns 7.4295 Melem/s |
| acquire_release/4  | 896.35ns 4.4625Melem/s | 1.2663 µs 3.1587 Melem/s | 852.99 ns 4.6894 Melem/s |
| acquire_release/16 | 5.6833 µs 2.8153 Melem/s | 15.253 µs 1.0490 Melem/s | 16.175 µs 989.17 Kelem/s |

Changes, and why each one helps (or didn't):

* After.1
    - Added ClusterGroup and partitioned clusters into available and busy so that try_acquire has available set, from which it can allocate skipping all busy clusters
    - Added ClusterWaitGroup and it helps with waking awaiting permit acquisition tasks
    - Added ClusterWaitGroupGuard implementing Drop so that waiting counter is updated when task is aborted
    - Added Drop implementation for Permit so that permit is released when dropped
    - Replaced clusters() and find() methods, with with_group() and with_group_mut() to ensure atomicity of acquire and release transactions.
* After.2
    - Moved `admissions` from ClusterPool to ClusterGroup

All tests are green.

Performance degraded under contention on RwLock.

Using RwLock to ensure atomicity of the transaction where ClusterState
is moved from `available` to `busy` together with `try_increment()`, or
from `busy` to `available` together with `decrement()`.

Design focuses on multi-threaded correctness, but I think needs more thought.
Original design based on a single vector of clusters, where then `try_acquire()` 
scans all, didn't hold the write lock on `groups` hashmap, so it performed better.

There would still be small contention on `admissions` Mutex, which btw is still
present. Maybe this `admissions` map could be removed, and instead we can have
counter inside ClusterGroup, which already sits in the hash map keyed by group name.



Selection policy, and why:

- Kept search for cluster with max available executors.

## Part 3: Waiting for a slot

## Part 4: Global admission across 6 pods

## Bonus: INC-5 and INC-6

## Before shipping, I would still want

-
