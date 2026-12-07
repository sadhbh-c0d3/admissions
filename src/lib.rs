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
use crossbeam::queue::SegQueue;
use parking_lot::RwLock;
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

#[derive(Default)]
struct Cluster {
    name: String,
    max_running: u64,
    /// Total admissions, monotonic.
    admissions: u64,
    /// Total releases, monotonic.
    releases: u64,
}

impl Cluster {
    fn from_config(config: &ClusterConfig) -> Self {
        Self {
            name: config.name.clone(),
            max_running: config.max_running,
            admissions: 0,
            releases: 0,
        }
    }

    fn running(&self) -> u64 {
        self.admissions.saturating_sub(self.releases)
    }

    fn available(&self) -> u64 {
        // available = max_running - admissions + releases
        self.max_running.saturating_sub(self.running())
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
    clusters: HashMap<String, Arc<RwLock<Cluster>>>,
    available: SegQueue<Arc<RwLock<Cluster>>>,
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
        let available = SegQueue::new();

        for cluster_config in config {
            let cluster = current
                .and_then(|group| group.clusters.get(&cluster_config.name).cloned())
                .unwrap_or_else(|| Arc::new(RwLock::new(Cluster::from_config(cluster_config))));

            // Preserve counters, but apply the latest configured capacity.
            cluster.write().max_running = cluster_config.max_running;

            available.push(Arc::clone(&cluster));
            clusters.insert(cluster_config.name.clone(), cluster);
        }

        let awaiter = current
            .map(|group| Arc::clone(&group.awaiter))
            .unwrap_or_else(|| Arc::new(ClusterGroupAwaiter::default()));

        Self {
            clusters,
            available,
            awaiter,
        }
    }

    fn max_available(&self) -> u64 {
        self.clusters
            .values()
            .map(|cluster| cluster.read().available())
            .max()
            .unwrap_or(0)
    }

    fn try_admit(cluster: &Arc<RwLock<Cluster>>) -> Option<String> {
        // Check and reserve under one upgradable read lock. Only one
        // upgradable reader exists at a time, while normal readers can still
        // run concurrently.
        let guard = cluster.upgradable_read();
        if guard.available() == 0 {
            return None;
        }

        let mut guard = parking_lot::RwLockUpgradableReadGuard::upgrade(guard);
        guard.admissions += 1;
        Some(guard.name.clone())
    }

    fn try_acquire(&self) -> Result<(Arc<RwLock<Cluster>>, String), AcquireError> {
        loop {
            let max_available = self.max_available();
            if max_available == 0 {
                return Err(AcquireError::Busy);
            }

            // The queue is a rotating list of every cluster in the group. Only
            // try clusters that currently have the maximum available capacity;
            // rotate everything else to the tail. If nobody wins, recompute the
            // maximum because the snapshot is stale after concurrent changes.
            let len = self.available.len();
            for _ in 0..len {
                let Some(cluster) = self.available.pop() else {
                    break;
                };

                let available = cluster.read().available();
                if available == max_available {
                    if let Some(name) = Self::try_admit(&cluster) {
                        self.available.push(Arc::clone(&cluster));
                        return Ok((cluster, name));
                    }
                }

                self.available.push(cluster);
            }
        }
    }

    fn release(cluster: &Arc<RwLock<Cluster>>, awaiter: &ClusterGroupAwaiter) {
        {
            let mut cluster = cluster.write();
            cluster.releases += 1;
        }
        awaiter.notify_one();
    }
}

pub struct ClusterPool {
    groups: ArcSwap<HashMap<String, ClusterGroup>>,
}

impl ClusterPool {
    pub fn new(config: PoolConfig) -> Arc<Self> {
        Arc::new(Self {
            groups: ArcSwap::from_pointee(
                config
                    .groups
                    .iter()
                    .map(|(name, clusters)| (name.clone(), ClusterGroup::from_config(clusters)))
                    .collect(),
            ),
        })
    }

    fn with_group<F, R>(&self, group: &str, f: F) -> Option<R>
    where
        F: FnOnce(&ClusterGroup) -> R,
    {
        let groups = self.groups.load_full();
        groups.get(group).map(f)
    }

    /// Admit one query to the least-loaded cluster of `group`, or fail fast with `Busy`.
    pub fn try_acquire(self: &Arc<Self>, group: &str) -> Result<Permit, AcquireError> {
        let Some(result) = self.with_group(group, |cluster_group| {
            cluster_group
                .try_acquire()
                .map(|(cluster, name)| (cluster, name, Arc::clone(&cluster_group.awaiter)))
        }) else {
            return Err(AcquireError::UnknownGroup);
        };

        let (cluster, name, awaiter) = result?;
        Ok(Permit {
            cluster,
            name,
            awaiter,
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
                .map(|cluster| cluster.read().running())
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
                .map(|cluster| cluster.read().admissions)
        })
        .unwrap_or_default()
        .unwrap_or_default()
    }

    /// Admin API: change a cluster's capacity at runtime.
    pub fn set_max_running(&self, group: &str, cluster: &str, max_running: u64) {
        self.with_group(group, |cluster_group| {
            if let Some(cluster) = cluster_group.clusters.get(cluster) {
                let cluster = cluster.upgradable_read();
                let old_max = cluster.max_running;
                if max_running == old_max {
                    return;
                }

                parking_lot::RwLockUpgradableReadGuard::upgrade(cluster).max_running = max_running;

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
            let next: HashMap<String, ClusterGroup> = config
                .groups
                .iter()
                .map(|(name, clusters)| {
                    let group =
                        ClusterGroup::from_config_preserving(clusters, current_groups.get(name));
                    (name.clone(), group)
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
                let mut cluster = cluster.write();
                let running = cluster.running();

                if target >= running {
                    // Raise running to the target without decreasing admissions.
                    cluster.admissions = cluster.releases.saturating_add(target);
                } else {
                    // Lower running to the target while keeping releases <= admissions.
                    cluster.releases = cluster.admissions.saturating_sub(target);
                }
            }
        });
    }
}

/// Proof of admission. The holder may run one query on `cluster()`.
pub struct Permit {
    cluster: Arc<RwLock<Cluster>>,
    name: String,
    awaiter: Arc<ClusterGroupAwaiter>,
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
        ClusterGroup::release(&self.cluster, &self.awaiter);
    }
}
