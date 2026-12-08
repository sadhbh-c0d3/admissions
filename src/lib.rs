//! Cluster admission control for a SQL gateway.
//!
//! A gateway fronts several *groups* of engine clusters (Trino, StarRocks, ...).
//! Every incoming query must be admitted to one cluster of its target group
//! before it is forwarded, and each cluster accepts at most `max_running`
//! concurrent queries. The gateway handles thousands of queries per second,
//! so `try_acquire` sits on the hot path of every request.
//!
//! See README.md for the tasks.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use crossbeam::queue::{ArrayQueue, SegQueue};
use tokio::sync::Notify;
use tokio::time::{sleep_until, Instant};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterConfig {
    pub name: String,
    pub max_running: u64,
}

impl ClusterConfig {
    pub fn new(name: impl Into<String>, max_running: u64) -> Self {
        Self {
            name: name.into(),
            max_running,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PoolConfig {
    pub groups: HashMap<String, Vec<ClusterConfig>>,
}

impl PoolConfig {
    pub fn group(mut self, name: impl Into<String>, clusters: Vec<ClusterConfig>) -> Self {
        self.groups.insert(name.into(), clusters);
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireError {
    /// The group does not exist in the current config.
    UnknownGroup,
    /// Every cluster in the group is at capacity.
    Busy,
    /// `acquire_timeout` waited for its full duration without getting a slot.
    Timeout,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseError {
    /// `release` on state that wasn't acquired from current group
    UnknownCluster,
    /// `decrement` failed
    DecrementError,
}

struct Cluster {
    name: String,
    max_running: AtomicU64,
    /// Queries currently admitted to this cluster. The authoritative counter.
    running: AtomicU64,
    /// Total admissions, monotonic. Used as a metric.
    admissions: AtomicU64,
}

impl Cluster {
    fn from_config(config: &ClusterConfig) -> Self {
        Self {
            name: config.name.clone(),
            max_running: AtomicU64::new(config.max_running),
            running: AtomicU64::new(0),
            admissions: AtomicU64::new(0),
        }
    }

    fn running(&self) -> u64 {
        self.running.load(Ordering::Relaxed)
    }

    fn max_running(&self) -> u64 {
        self.max_running.load(Ordering::Relaxed)
    }

    /// Reserve a slot if the cluster is below its current capacity.
    ///
    /// Returns the running count *after* the increment, which the caller uses
    /// to decide whether the cluster still needs to stay in the available
    /// queue.
    fn try_admit(&self) -> Option<u64> {
        self.running
            .fetch_update(Ordering::SeqCst, Ordering::Relaxed, |current| {
                if current < self.max_running.load(Ordering::Relaxed) {
                    Some(current + 1)
                } else {
                    None
                }
            })
            .ok()
            .map(|previous| {
                self.admissions.fetch_add(1, Ordering::Relaxed);
                previous + 1
            })
    }

    /// Give a slot back.
    ///
    /// Returns the running count *before* the decrement, which the caller uses
    /// to detect the full -> not-full transition. Never underflows: a release
    /// without a matching admission is rejected and the counter is restored.
    fn try_release(&self) -> Option<u64> {
        let previous = self.running.fetch_sub(1, Ordering::SeqCst);
        if previous == 0 {
            self.running.fetch_add(1, Ordering::Relaxed);
            None
        } else {
            Some(previous)
        }
    }
}

const WAITER_WAITING: u8 = 0;
const WAITER_NOTIFIED: u8 = 1;
const WAITER_CANCELLED: u8 = 2;
const WAITER_DONE: u8 = 3;

struct Waiter {
    notify: Notify,
    state: AtomicU8,
}

impl Waiter {
    fn new() -> Self {
        Self {
            notify: Notify::new(),
            state: AtomicU8::new(WAITER_WAITING),
        }
    }
}

/// One entry per task currently waiting for a slot.
///
/// `Notify` alone cannot be removed from the queue, so the state lets a
/// cancelled/timed-out waiter be skipped by `release` instead of swallowing a
/// wakeup.
struct ClusterGroupAwaiter {
    queue: SegQueue<Arc<Waiter>>,
    waiting: AtomicU64,
}

impl Default for ClusterGroupAwaiter {
    fn default() -> Self {
        Self {
            queue: SegQueue::new(),
            waiting: AtomicU64::new(0),
        }
    }
}

impl ClusterGroupAwaiter {
    fn begin_waiting(self: &Arc<Self>, waiter: Arc<Waiter>) -> WaiterGuard {
        waiter.state.store(WAITER_WAITING, Ordering::Release);
        self.waiting.fetch_add(1, Ordering::Relaxed);
        WaiterGuard {
            awaiter: Arc::clone(self),
            waiter,
            completed: false,
        }
    }

    fn waiting_count(&self) -> u64 {
        self.waiting.load(Ordering::Relaxed)
    }

    fn notify_one(&self) {
        while let Some(waiter) = self.queue.pop() {
            if waiter
                .state
                .compare_exchange(
                    WAITER_WAITING,
                    WAITER_NOTIFIED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                waiter.notify.notify_one();
                return;
            }
        }
    }
}

struct WaiterGuard {
    awaiter: Arc<ClusterGroupAwaiter>,
    waiter: Arc<Waiter>,
    completed: bool,
}

impl WaiterGuard {
    fn complete(mut self) {
        self.completed = true;
        self.waiter.state.store(WAITER_DONE, Ordering::Release);
    }
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if !self.completed {
            // If a release already handed us a wakeup, pass it on instead of
            // losing the wakeup when this future is cancelled or times out.
            if self.waiter.state.swap(WAITER_CANCELLED, Ordering::AcqRel) == WAITER_NOTIFIED {
                self.awaiter.notify_one();
            }
        }
        self.awaiter.waiting.fetch_sub(1, Ordering::Relaxed);
    }
}

struct ClusterGroup {
    clusters: HashMap<String, Arc<Cluster>>,
    /// Clusters with more than 50% of their capacity free.
    available: ArrayQueue<Arc<Cluster>>,
    /// Clusters with at most 50% of their capacity free, but not full.
    ready: ArrayQueue<Arc<Cluster>>,
    awaiter: Arc<ClusterGroupAwaiter>,
}

impl ClusterGroup {
    fn from_config(config: &[ClusterConfig]) -> Self {
        Self::from_config_preserving(config, None)
    }

    /// Build a group from `config`, reusing cluster identities from `current`
    /// when a cluster with the same name already exists.
    fn from_config_preserving(config: &[ClusterConfig], current: Option<&ClusterGroup>) -> Self {
        let mut clusters = HashMap::with_capacity(config.len());

        for cluster_config in config {
            let cluster = current
                .and_then(|group| group.clusters.get(&cluster_config.name).cloned())
                .unwrap_or_else(|| Arc::new(Cluster::from_config(cluster_config)));

            // Preserve counters, but apply the latest configured capacity.
            cluster
                .max_running
                .store(cluster_config.max_running, Ordering::SeqCst);

            clusters.insert(cluster_config.name.clone(), cluster);
        }

        let awaiter = current
            .map(|group| Arc::clone(&group.awaiter))
            .unwrap_or_else(|| Arc::new(ClusterGroupAwaiter::default()));

        // Normally there is at most one entry per cluster, so `clusters.len()`
        // is the exact bound. The empty-queue scan can briefly enqueue a
        // cluster a second time under heavy contention, so leave headroom;
        // `enqueue_by_capacity` drops a push only if that headroom is exceeded.
        let capacity = clusters.len().saturating_mul(4).max(1);

        let group = Self {
            clusters,
            available: ArrayQueue::new(capacity),
            ready: ArrayQueue::new(capacity),
            awaiter,
        };

        for cluster in group.clusters.values() {
            group.enqueue_by_capacity(cluster, cluster.running());
        }

        group
    }

    /// Condition 1: high-capacity clusters go to `available`, the rest to
    /// `ready`. A full cluster is not queued at all.
    fn enqueue_by_capacity(&self, cluster: &Arc<Cluster>, running: u64) {
        let max_running = cluster.max_running();
        let capacity = max_running.saturating_sub(running);
        if capacity == 0 {
            return;
        }

        if capacity > max_running / 2 {
            let _ = self.available.push(Arc::clone(cluster));
        } else {
            let _ = self.ready.push(Arc::clone(cluster));
        }
    }

    fn try_admit(&self, cluster: &Arc<Cluster>) -> Option<String> {
        let running_after = cluster.try_admit()?;
        self.enqueue_by_capacity(cluster, running_after);
        Some(cluster.name.clone())
    }

    fn try_acquire(&self) -> Result<(Arc<Cluster>, String), AcquireError> {
        loop {
            if let Some(cluster) = self.available.pop() {
                if let Some(name) = self.try_admit(&cluster) {
                    return Ok((cluster, name));
                }

                // A capacity cut or a reload can leave an entry in the queue
                // for a cluster that is now full. Drop it and try the next one.
                continue;
            }

            // `available` is empty: rotate through `ready`, reclassifying each
            // cluster after the admission.
            while let Some(cluster) = self.ready.pop() {
                if let Some(name) = self.try_admit(&cluster) {
                    return Ok((cluster, name));
                }
            }

            // Both queues are empty. That normally means the group is full, but
            // it is also briefly true while another thread has popped the only
            // entry and is about to put it back. Scan the clusters so we don't
            // report `Busy` while capacity is actually free.
            for cluster in self.clusters.values() {
                if let Some(name) = self.try_admit(cluster) {
                    return Ok((Arc::clone(cluster), name));
                }
            }

            return Err(AcquireError::Busy);
        }
    }

    fn release(&self, cluster: &Arc<Cluster>, awaiter: &ClusterGroupAwaiter) {
        if let Some(running_before) = cluster.try_release() {
            // Only the release that takes the cluster from full to not-full
            // has to re-queue it; otherwise it is already in one of the queues.
            if running_before == cluster.max_running() {
                self.enqueue_by_capacity(cluster, running_before.saturating_sub(1));
            }
            awaiter.notify_one();
        }
    }
}

pub struct ClusterPool {
    groups: ArcSwap<HashMap<String, Arc<ClusterGroup>>>,
}

impl ClusterPool {
    pub fn new(config: PoolConfig) -> Arc<Self> {
        Arc::new(Self {
            groups: ArcSwap::from_pointee(
                config
                    .groups
                    .iter()
                    .map(|(name, clusters)| {
                        (name.clone(), Arc::new(ClusterGroup::from_config(clusters)))
                    })
                    .collect(),
            ),
        })
    }

    fn with_group<F, R>(&self, group: &str, f: F) -> Option<R>
    where
        F: FnOnce(&Arc<ClusterGroup>) -> R,
    {
        let groups = self.groups.load_full();
        groups.get(group).map(f)
    }

    /// Admit one query to a cluster of `group` that has free capacity, or fail
    /// fast with `Busy`.
    pub fn try_acquire(self: &Arc<Self>, group: &str) -> Result<Permit, AcquireError> {
        let Some(result) = self.with_group(group, |cluster_group| {
            cluster_group.try_acquire().map(|(cluster, name)| {
                (
                    cluster,
                    name,
                    Arc::clone(&cluster_group.awaiter),
                    Arc::clone(cluster_group),
                )
            })
        }) else {
            return Err(AcquireError::UnknownGroup);
        };

        let (cluster, name, awaiter, cluster_group) = result?;
        Ok(Permit {
            cluster,
            name,
            awaiter,
            group: cluster_group,
        })
    }

    /// Part 3: like `try_acquire`, but wait up to `wait` for a slot to free up.
    pub async fn acquire_timeout(
        self: &Arc<Self>,
        group: &str,
        wait: Duration,
    ) -> Result<Permit, AcquireError> {
        // Optimistic fast path.
        match self.try_acquire(group) {
            Ok(permit) => return Ok(permit),
            Err(AcquireError::Busy) => {}
            Err(err) => return Err(err),
        }

        let awaiter = self
            .with_group(group, |cluster_group| Arc::clone(&cluster_group.awaiter))
            .ok_or(AcquireError::UnknownGroup)?;

        let waiter = Arc::new(Waiter::new());
        let guard = awaiter.begin_waiting(Arc::clone(&waiter));
        let deadline = Instant::now() + wait;

        loop {
            // Register before checking capacity. Creating `notified` before the
            // check ensures a release between check and `select!` is retained by
            // Tokio's `Notify` permit.
            awaiter.queue.push(Arc::clone(&waiter));
            let notified = waiter.notify.notified();

            match self.try_acquire(group) {
                Ok(permit) => {
                    guard.complete();
                    return Ok(permit);
                }
                Err(AcquireError::Busy) => {}
                Err(err) => return Err(err),
            }

            tokio::select! {
                _ = sleep_until(deadline) => {
                    return Err(AcquireError::Timeout);
                }
                _ = notified => {
                    // A release popped and notified us. Prepare to re-register
                    // if another caller took the slot first.
                    let _ = waiter.state.compare_exchange(
                        WAITER_NOTIFIED,
                        WAITER_WAITING,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                }
            }
        }
    }

    /// Current running count for a cluster, or `None` if it is not in the current config.
    pub fn running(&self, group: &str, cluster: &str) -> Option<u64> {
        self.with_group(group, |cluster_group| {
            cluster_group
                .clusters
                .get(cluster)
                .map(|cluster| cluster.running())
        })?
    }

    /// Number of callers currently waiting inside `acquire_timeout` for `group`.
    pub fn queued(&self, group: &str) -> u64 {
        self.with_group(group, |cluster_group| cluster_group.awaiter.waiting_count())
            .unwrap_or_default()
    }

    /// Total queries ever admitted to a cluster (a metric scraped by Prometheus).
    pub fn admissions(&self, group: &str, cluster: &str) -> u64 {
        self.with_group(group, |cluster_group| {
            cluster_group
                .clusters
                .get(cluster)
                .map(|cluster| cluster.admissions.load(Ordering::Relaxed))
        })
        .unwrap_or_default()
        .unwrap_or_default()
    }

    /// Admin API: change a cluster's capacity at runtime.
    pub fn set_max_running(&self, group: &str, cluster: &str, max_running: u64) {
        self.with_group(group, |cluster_group| {
            if let Some(cluster) = cluster_group.clusters.get(cluster) {
                let old_max = cluster.max_running.swap(max_running, Ordering::SeqCst);
                if old_max == max_running {
                    return;
                }

                // A cluster with spare capacity is kept in a queue; one that
                // was full is not. Re-add it when capacity is raised.
                let running = cluster.running();
                if max_running > old_max && running >= old_max && running < max_running {
                    cluster_group.enqueue_by_capacity(cluster, running);
                }

                if max_running > old_max {
                    cluster_group.awaiter.notify_one();
                }
            }
        });
    }

    /// Bonus: swap in a new config while queries are in flight.
    ///
    /// A cluster keeps its identity across reloads by (group, name). Clusters removed
    /// from the config take no new queries; clusters added to it take traffic at once.
    pub fn reload(&self, config: PoolConfig) {
        self.groups.rcu(|current_groups| {
            let next: HashMap<String, Arc<ClusterGroup>> = config
                .groups
                .iter()
                .map(|(name, clusters)| {
                    let group = ClusterGroup::from_config_preserving(
                        clusters,
                        current_groups.get(name).map(|g| &**g),
                    );
                    (name.clone(), Arc::new(group))
                })
                .collect();
            next
        });
    }

    /// Bonus: correct a cluster's running counter against the engine's own count.
    /// `fetch` asks the engine how many queries it is running; it is slow.
    pub async fn reconcile<F, Fut>(&self, group: &str, cluster: &str, fetch: F)
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = u64>,
    {
        let target = fetch().await;

        self.with_group(group, |cluster_group| {
            if let Some(cluster) = cluster_group.clusters.get(cluster) {
                let previous = cluster.running.swap(target, Ordering::SeqCst);
                let max_running = cluster.max_running();

                // The engine says there is spare capacity again, but the
                // cluster was full (and therefore out of both queues).
                if target < max_running && previous >= max_running {
                    cluster_group.enqueue_by_capacity(cluster, target);
                }
            }
        });
    }
}

/// Proof of admission. The holder may run one query on `cluster()`.
pub struct Permit {
    cluster: Arc<Cluster>,
    name: String,
    awaiter: Arc<ClusterGroupAwaiter>,
    group: Arc<ClusterGroup>,
}

impl Permit {
    pub fn cluster(&self) -> &str {
        &self.name
    }

    /// Give the slot back once the query has finished.
    pub fn release(self) {
        // Drop does the work.
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.group.release(&self.cluster, &self.awaiter);
    }
}
