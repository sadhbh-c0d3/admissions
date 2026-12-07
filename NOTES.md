# Notes

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | | | |
| INC-2 | | | |
| INC-3 | | | |
| INC-4 | | | |

I haven't looked into these. Primarily making code pass tests that were included and working on getting best performance.

I found this interesting. I made 6 versions to find best performance, and results at the end have surprised me.
However I think I should have expected that moving Arc's between two Vec's won't help performance, and will only 
make it worse due to required locking.

Eventually I went back to having single Vec, and O(n) scan for max available, however I removed RwLock from the HashMap
and replaced with ArcSwap, which allows for concurrent lock-free readonly access. Had to use ArcSwap to support reload.
In fact ArcSwap is specifically suitable for such cases, where state is rebuilt when configuration is reloaded, and
otherwise stays immutable.

I had fun doing this, so I went on a longer route.

## Part 2: Performance

Machine (CPU and core count): MacBook Air M2 (4 Efficiency + 4 Performance CPU cores)

| Bench | Before | After.1 | After.2 | After.3 | After.4 | After.5 | After.6 | After.7 | After.8 | After.9 |
|-------|--------|---------|---------|---------|---------|---------|---------|---------|---------|---------|
| acquire_release/1  | 556.73ns 1.7962Melem/s | 201.92 ns 4.9524 Melem/s | 134.60 ns 7.4295 Melem/s | 147.57 ns 6.7762 Melem/s | 127.33 ns 7.8535 Melem/s | 122.71 ns 8.1490 Melem/s | 124.97 ns 8.0020 Melem/s | 126.26 ns 7.9200 Melem/s | 121.24 ns 8.2479 Melem/s | 122.43 ns 8.1681 Melem/s |
| acquire_release/4  | 896.35ns 4.4625Melem/s | 1.2663 µs 3.1587 Melem/s | 852.99 ns 4.6894 Melem/s | 1.1996 µs 3.3343 Melem/s | 1.1556 µs 3.4615 Melem/s | 191.92 ns 20.842 Melem/s | 611.86 ns 6.5375 Melem/s | 625.27 ns 6.3972 Melem/s | 608.63 ns 6.5722 Melem/s | 612.34 ns 6.5323 Melem/s |
| acquire_release/16 | 5.6833 µs 2.8153 Melem/s | 15.253 µs 1.0490 Melem/s | 16.175 µs 989.17 Kelem/s | 17.115 µs 934.83 Kelem/s | 15.601 µs 1.0256 Melem/s | 715.05 ns 22.376 Melem/s | 2.3300 µs 6.8670 Melem/s | 2.3154 µs 6.9101 Melem/s | 2.2378 µs 7.1499 Melem/s | 1.9684 µs 8.1283 Melem/s |

Changes, and why each one helps (or didn't):

* After.1
    - Added ClusterGroup and partitioned clusters into available and busy so that try_acquire has available set, from which it can allocate skipping all busy clusters
    - Added ClusterWaitGroup and it helps with waking awaiting permit acquisition tasks
    - Added ClusterWaitGroupGuard implementing Drop so that waiting counter is updated when task is aborted
    - Added Drop implementation for Permit so that permit is released when dropped
    - Replaced clusters() and find() methods, with with_group() and with_group_mut() to ensure atomicity of acquire and release transactions.
* After.2
    - Moved `admissions` from ClusterPool to ClusterGroup
    - Performance improved as compared to After.1
* After.3
    - Replaced RwLock for whole `groups` hashmap, with individual RwLocks for each ClusterGroup.
    - Placed `groups` into ArcSwap so that `reload()` is possible.
    - Surprisingly performance dropped as compard to After.2
* After.4
    - Moved RwLock inside ClusterGroup to hold ClusterGroupSet
* After.5
    - Got rid of RwLock and brought `available` and `busy` back to single Vec of `clusters`.
* After.6
    - Fixed transactionality of the `try_increment` and added transactionality to to `try_decrement`, to ensure we don't go below 0.
* After.7
    - Done a bit of cleanup
* After.8
    - Done tweaks to `try_increment` and `try_decrement`.
    - Added identity preservation for `reload()`.
* After.9
    - Change made by OpenCode (BigPickle) under my guidance
    - Added incidents tests, ran against initial repo (all fail), and against latest change (all pass)

All tests are green.

Performance degraded under contention on RwLock.

Using RwLock to ensure atomicity of the transaction where ClusterState is moved
from `available` to `busy` together with `try_increment()`, or from `busy` to
`available` together with `decrement()`.

Design focuses on multi-threaded correctness, but I think needs more thought.
Original design based on a single vector of clusters, where then `try_acquire()`
scans all, didn't hold the write lock on `groups` hashmap, so it performed
better.

~There would still be small contention on `admissions` Mutex, which btw is still
present. Maybe this `admissions` map could be removed, and instead we can have
counter inside ClusterGroup, which already sits in the hash map keyed by group
name.~

The `admissions` were moved to each individual ClusterGroup reducing number of
locks required per `try_acquire` to single lock.

After removing RwLock from `groups` and placing it into an ArcSwap and giving
individual RwLock to each ClusterGroup performance unexpectedly dropped in
tests.

At this stage it is unclear where performance is dropping, and perhaps the
benchmark itself could be a problem. Solution using individual RwLock for each
ClusterGroup should be relatively resistant to contention if there is many
`try_acquire` spread across multiple groups.

More work would be required to find out the most efficient approach.

I was thinking of using BinaryHeap for `available` instead of the iteration over
available clusters. That would require removal top of the heap and reinsertion.
The used Vec could be turned into HashSet perhaps. I would test that.
Also perhaps locking is unnecessary if we are not moving from `available` into
`busy`. Could think of first attempting to `try_increment()` and that could
return count, then based on count could be moved to `busy`.

Thinking of `admissions` they could be made atomic, and hashmap could be
initialized in ClusterGroup::new().

The After.5 shows that moving items from `available` to `busy` was causing
unnecessary contention on the RwLock that guarded the transaction. Removed
the RwLock and brought them back into single `clusters` Vec, which is all
scanned to find max available on each `try_acquire`. Perhaps idea to use
two vectors one for `available` and one for `busy` to avoid scanning for
clusters that are busy, didn't realy improve performance. The cost of
acquiring RwLock, which caused thread serialisation, is much higher than
simple CPU-bound O(n) scan for least loaded cluster. This shows that
under high concurrency conditions, algorithms that may appear as having
higher algorithmic complexity cost still win with anything of theorerical
better complexity that would require state updates. Algorithms of better
complexity usually operate on mutable data, which would require locking
in concurrent scenarios, which results in worse performance than simple
O(n) linear scan. 

THE AFTER.5 SOLUTION IS COMPLETELY LOCK-FREE.

However After.5 solution has test failure in `no_lost_wakeups_under_load`.
Further work would be required to trace that down.

The After.6 solution fixes atomicity of `try_increment` and adds transactionality to `try_decrement`.
These additions had slightly negative impact on performance, however they are necessary for thread-safety.


Selection policy, and why:

- Kept search for cluster with max available executors.

## Part 3: Waiting for a slot

## Part 4: Global admission across 6 pods

## Bonus: INC-5 and INC-6

## Before shipping, I would still want

-
