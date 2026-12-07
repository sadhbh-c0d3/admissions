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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use tokio::sync::Notify;
use tokio::time::sleep_until;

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

#[derive(Debug)]
struct ClusterState {
    name: String,
    max_running: AtomicU64,
    running: AtomicU64,
}

impl ClusterState {
    fn new(config: &ClusterConfig) -> Self {
        Self {
            name: config.name.clone(),
            max_running: AtomicU64::new(config.max_running),
            running: AtomicU64::new(0),
        }
    }

    fn running(&self) -> u64 {
        self.running.load(Ordering::Relaxed)
    }

    fn max_running(&self) -> u64 {
        self.max_running.load(Ordering::Relaxed)
    }

    fn available(&self) -> u64 {
        self.max_running().saturating_sub(self.running())
    }

    fn set_max_running(&self, max_running: u64) {
        // it's not a destructive race, but number of running instances might
        // exceed max_running if we change it like this.
        self.max_running.store(max_running, Ordering::SeqCst);
    }

    fn set_running(&self, running: u64) {
        // see comment in set_max_running
        self.running.store(running, Ordering::SeqCst);
    }

    fn try_increment(&self) -> bool {
        let max_running = self.max_running();
        self.running
            .fetch_update(Ordering::SeqCst, Ordering::Relaxed, |current| {
                if current < max_running {
                    Some(current + 1)
                } else {
                    None
                }
            })
            .is_ok()
    }

    fn try_decrement(&self) -> bool {
        // try optimistic decrement
        let count = self.running.fetch_sub(1, Ordering::SeqCst);
        if count < 1 {
            // apply correction
            self.running.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        return true;
    }
}

struct ClusterWaitGroup {
    notify: Notify,
    waiting: AtomicU64,
}

struct ClusterWaitGroupGuard<'a> {
    wait_group: &'a ClusterWaitGroup,
}

impl<'a> ClusterWaitGroupGuard<'a> {
    fn begin_waiting(wait_group: &'a ClusterWaitGroup) -> ClusterWaitGroupGuard<'a> {
        wait_group.waiting.fetch_add(1, Ordering::Relaxed);
        ClusterWaitGroupGuard { wait_group }
    }

    fn end_waiting(self) {
        // drop will take care
    }
}

impl<'a> Drop for ClusterWaitGroupGuard<'a> {
    fn drop(&mut self) {
        // TODO: what if we accidentally go below 0?
        self.wait_group.waiting.fetch_sub(1, Ordering::Relaxed);
    }
}

impl ClusterWaitGroup {
    fn new() -> Self {
        ClusterWaitGroup {
            notify: Notify::new(),
            waiting: AtomicU64::new(0),
        }
    }

    fn begin_waiting<'a>(&'a self) -> ClusterWaitGroupGuard<'a> {
        ClusterWaitGroupGuard::begin_waiting(self)
    }

    fn waiting_count(&self) -> u64 {
        self.waiting.load(Ordering::Relaxed)
    }
}

struct ClusterGroupClusters {
    clusters: Vec<Arc<ClusterState>>,
}

impl ClusterGroupClusters {
    fn find_best_candidate(&self) -> Option<&Arc<ClusterState>> {
        // Least-loaded selection: the candidate with the most free slots wins.
        // Only clusters with free capacity are candidates; if there are none,
        // the group is busy. Selection is just a hint, so `try_acquire` retries
        // if another thread takes the chosen cluster's slot first.
        // Could consider using Heap, though small Vec might be faster. Problem
        // is that Heap would be mutated, and that would require lock and when
        // we just do linear scan, multiple threads can proceed simultaneously.
        self.clusters
            .iter()
            .map(|cluster| (cluster, cluster.available()))
            .filter(|(_, available)| *available > 0)
            .max_by_key(|(_, available)| *available)
            .map(|(cluster, _)| cluster)
    }

    fn find(&self, name: &str) -> Option<&Arc<ClusterState>> {
        self.clusters.iter().find(|s| s.name == name)
    }
}

struct ClusterGroup {
    clusters: ClusterGroupClusters,
    wait_group: Arc<ClusterWaitGroup>,
    admissions: HashMap<String, AtomicU64>,
}

impl ClusterGroup {
    fn new(clusters: &Vec<ClusterConfig>) -> Self {
        ClusterGroup {
            clusters: ClusterGroupClusters {
                clusters: clusters
                    .iter()
                    .map(|c| Arc::new(ClusterState::new(c)))
                    .collect(),
            },
            wait_group: Arc::new(ClusterWaitGroup::new()),
            admissions: HashMap::from_iter(
                clusters.iter().map(|c| (c.name.clone(), AtomicU64::new(0))),
            ),
        }
    }

    fn try_acquire(&self) -> Result<Arc<ClusterState>, AcquireError> {
        loop {
            let state = self
                .clusters
                .find_best_candidate()
                .ok_or_else(|| AcquireError::Busy)?;

            // The candidate is only a hint: another thread may have taken its
            // last free slot since it was selected. In that case retry the
            // selection instead of treating the whole group as busy.
            if !state.try_increment() {
                continue;
            }

            self.admissions
                .get(&state.name)
                .map(|c| c.fetch_add(1, Ordering::Relaxed));

            return Ok(state.clone());
        }
    }

    fn release(&self, name: &str) -> Result<(), ReleaseError> {
        let state = self
            .clusters
            .find(name)
            .cloned()
            .ok_or_else(|| ReleaseError::UnknownCluster)?;

        // Decrement count of acquired permits, and if cluster was busy move it
        // back to available.
        state
            .try_decrement()
            .then_some(())
            .ok_or_else(|| ReleaseError::DecrementError)?;

        // Notify task awaiting acquisition if any
        self.wait_group.notify.notify_one();
        Ok(())
    }

    fn find(&self, name: &str) -> Option<Arc<ClusterState>> {
        self.clusters
            .clusters
            .iter()
            .find(|s| s.name == name)
            .cloned()
    }
}

pub struct ClusterPool {
    groups: ArcSwap<HashMap<String, ClusterGroup>>,
}

impl ClusterPool {
    pub fn new(config: PoolConfig) -> Arc<Self> {
        Arc::new(Self {
            groups: ArcSwap::from_pointee(build_groups(&config)),
        })
    }

    fn with_group<F, R>(&self, group: &str, f: F) -> Option<R>
    where
        F: FnOnce(&ClusterGroup) -> R,
    {
        let groups = self.groups.load_full();
        let cluster_group = groups.get(group)?;
        Some(f(cluster_group))
    }

    /// Admit one query to the least-loaded cluster of `group`, or fail fast with `Busy`.
    pub fn try_acquire(self: &Arc<Self>, group: &str) -> Result<Permit, AcquireError> {
        // Under write lock perform acuire of best cluster in the group.
        // We have to do whole operation under lock as it needs to be an atomic transaction.
        let Some(acquire_res) = self.with_group(group, |clusters| clusters.try_acquire()) else {
            return Err(AcquireError::UnknownGroup);
        };

        let state = acquire_res?;
        let name = state.name.clone();

        Ok(Permit {
            pool: Arc::clone(self),
            group: group.to_string(),
            cluster: name,
        })
    }

    /// Part 3: like `try_acquire`, but wait up to `wait` for a slot to free up.
    pub async fn acquire_timeout(
        self: &Arc<Self>,
        group: &str,
        wait: Duration,
    ) -> Result<Permit, AcquireError> {
        // First, start optimistic, and try to acquire avoiding unnecessary search
        let aquire_res = self.try_acquire(group);
        match aquire_res {
            Err(AcquireError::Busy) => {}
            Err(err) => return Err(err),
            Ok(res) => {
                return Ok(res);
            }
        }

        // Pessimistic, we need to wait until cluster is available, find group's notify.
        let wait_group = self
            .with_group(group, |cluster_group| cluster_group.wait_group.clone())
            .ok_or_else(|| AcquireError::UnknownGroup)?;

        let wait_guard = wait_group.begin_waiting();

        // Loop until timeout or permit acquired successfully
        let timeout_at: tokio::time::Instant = tokio::time::Instant::now() + wait;
        loop {
            tokio::select! {
                _ = sleep_until(timeout_at) => {
                    return Err(AcquireError::Timeout);
                }
                _ = wait_group.notify.notified() => {
                    // select notify signalled =>
                    let aquire_res = self.try_acquire(group);
                    match aquire_res {
                        Err(AcquireError::Busy) => {}
                        Err(err) => {
                            return Err(err)
                        },
                        Ok(res) => {
                            wait_guard.end_waiting();
                            return Ok(res)
                        },
                    }
                }
            }
        }
    }

    fn release(&self, group: &str, cluster: &str) {
        self.with_group(group, |cluster_group| cluster_group.release(cluster))
            .expect("Failed to find group")
            .expect("Failed to release cluster")
    }

    /// Current running count for a cluster, or `None` if it is not in the current config.
    pub fn running(&self, group: &str, cluster: &str) -> Option<u64> {
        self.with_group(group, |cluster_group| {
            cluster_group.find(cluster).map(|x| x.running())
        })?
    }

    /// Number of callers currently waiting inside `acquire_timeout` for `group`.
    pub fn queued(&self, group: &str) -> u64 {
        self.with_group(group, |cluster_group| {
            cluster_group.wait_group.waiting_count()
        })
        .unwrap_or_default() // TODO: do we really want to return 0 if group not found?
    }

    /// Total queries ever admitted to a cluster (a metric scraped by Prometheus).
    pub fn admissions(&self, group: &str, cluster: &str) -> u64 {
        self.with_group(group, |cluster_group| {
            cluster_group
                .admissions
                .get(cluster)
                .map(|x| x.load(Ordering::Relaxed))
        })
        .unwrap_or_default()
        .unwrap_or_default()
    }

    /// Admin API: change a cluster's capacity at runtime.
    pub fn set_max_running(&self, group: &str, cluster: &str, max_running: u64) {
        self.with_group(group, |cluster_group| {
            cluster_group
                .find(cluster)
                .map(|x| x.set_max_running(max_running))
        });
    }

    /// Bonus: swap in a new config while queries are in flight.
    ///
    /// A cluster keeps its identity across reloads by (group, name). Clusters removed
    /// from the config take no new queries; clusters added to it take traffic at once.
    pub fn reload(&self, config: PoolConfig) {
        self.groups.rcu(|current_groups| {
            let mut new_groups = build_groups(&config);
            for (current_group_name, current_cluster_group) in current_groups.iter() {
                if let Some(new_group) = new_groups.get_mut(current_group_name) {
                    new_group.clusters.clusters.retain_mut(|new_cluster| {
                        if let Some(current_cluster) =
                            current_cluster_group.clusters.find(&new_cluster.name)
                        {
                            // retain identity, i.e. keep existing clusters
                            // NOTE: if configuration is reloaded second time and
                            // includes now excluded clusters we won't be able
                            // to bring them back, as clusters that are not present
                            // in current configuration will be forgotten.
                            *new_cluster = current_cluster.clone();
                        }
                        true
                    });
                }
            }
            new_groups
        });
    }

    /// Bonus: correct a cluster's running counter against the engine's own count.
    /// `fetch` asks the engine how many queries it is running; it is slow.
    pub async fn reconcile<F, Fut>(&self, group: &str, cluster: &str, fetch: F)
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = u64>,
    {
        // Race condition - the number of running on the engine side may change
        // even by another thread acquiring another permit just when we are reconcilling.
        // We don't want to call fetch() under the lock (inside `wait_group`), and we also
        // can't because `fetch()` is async.
        let target = fetch().await;

        self.with_group(group, |cluster_group| {
            cluster_group.find(cluster).map(|c| c.set_running(target))
        })
        .expect("Failed to reconcile");
    }
}

fn build_groups(config: &PoolConfig) -> HashMap<String, ClusterGroup> {
    config
        .groups
        .iter()
        .map(|(group, clusters)| {
            let cluster_group = ClusterGroup::new(clusters);
            (group.clone(), cluster_group)
        })
        .collect()
}

/// Proof of admission. The holder may run one query on `cluster()`.
pub struct Permit {
    pool: Arc<ClusterPool>,
    group: String,
    cluster: String,
}

impl Permit {
    pub fn cluster(&self) -> &str {
        &self.cluster
    }

    /// Give the slot back once the query has finished.
    pub fn release(self) {
        // drop will take care
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.pool.release(&self.group, &self.cluster);
    }
}
