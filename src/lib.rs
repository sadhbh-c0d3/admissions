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
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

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
        self.max_running() - self.running()
    }

    fn set_max_running(&self, max_running: u64) {
        // FIXME: Race condition!!!
        self.max_running.store(max_running, Ordering::Relaxed);
    }

    fn set_running(&self, running: u64) {
        // FIXME: Race condition!!!
        self.running.store(running, Ordering::Relaxed);
    }

    fn try_increment(&self) -> bool {
        // This sequence of operations is not atomic, but we call
        // try_increment() under write lock in ClusterGroup.
        let current = self.running.load(Ordering::Relaxed);
        if current >= self.max_running() {
            return false;
        }
        self.running.store(current + 1, Ordering::Relaxed);
        true
    }

    fn decrement(&self) {
        self.running.fetch_sub(1, Ordering::Relaxed);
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

struct ClusterGroup {
    // Considerations
    // We're moving from one to other, could use HashSet instead.
    // We're searching for highest available, could use Heap.
    // Vec is cheaper, and we use efficiency trick putting last element in place of removed one.
    available: Vec<Arc<ClusterState>>,
    busy: Vec<Arc<ClusterState>>,
    wait_group: Arc<ClusterWaitGroup>,
    admissions: HashMap<String, u64>,
}

impl ClusterGroup {
    fn new(clusters: &Vec<ClusterConfig>) -> Self {
        ClusterGroup {
            available: clusters
                .iter()
                .map(|c| Arc::new(ClusterState::new(c)))
                .collect(),
            busy: Vec::new(),
            wait_group: Arc::new(ClusterWaitGroup::new()),
<<<<<<< Updated upstream
            admissions: HashMap::new(),
=======
            admissions: HashMap::from_iter(clusters.iter().map(|c| (c.name.clone(), 0))),
>>>>>>> Stashed changes
        }
    }

    fn try_acquire(&mut self) -> Result<Arc<ClusterState>, AcquireError> {
        // Least-loaded selection: the candidate with the most free slots wins.
        // Could consider using Heap, though small Vec might be faster.
        let (index, state) = self
            .available
            .iter()
            .enumerate()
            .max_by_key(|(_, c)| c.available())
            .ok_or_else(|| AcquireError::Busy)?;

        // First increment count of acquired permits.
        state
            .try_increment()
            .then_some(())
            .ok_or_else(|| AcquireError::Busy)?;

        // Clone and shadow old variable
        let state = state.clone();

        // Move into busy set
        if state.available() == 0 {
            // Remove efficiently by replacing with last element
            if let Some(last) = self.available.pop() {
                if index != self.available.len() {
                    self.available[index] = last;
                }
            } else {
                self.available.clear();
            }
            self.busy.push(state.clone());
        }

        *self.admissions.entry(state.name.clone()).or_insert(0) += 1;

        Ok(state.clone())
    }

    fn release(&mut self, name: &str) -> Result<(), ReleaseError> {
        let was_busy = self
            .busy
            .iter()
            .enumerate()
            .find(|(_, s)| s.name == name)
            .map(|(i, s)| (i, s.clone()));

        match was_busy {
            Some((index, state)) => {
                // Decrement count of acquired permits, and if cluster was busy move it
                // back to available.
                state.decrement();

                if let Some(last) = self.busy.pop() {
                    if index != self.busy.len() {
                        self.busy[index] = last;
                    }
                } else {
                    self.busy.clear();
                }
                self.available.push(state.clone());
            }
            None => {
                let state = self
                    .available
                    .iter()
                    .find(|s| s.name == name)
                    .ok_or_else(|| ReleaseError::UnknownCluster)?;

                // decrement acquired permits
                state.decrement();
            }
        }

        // Need to notify whenever there is one released, because many could
        // have queued waiting, and we could be releasing many in a batch, so
        // we wouldn't necessarily be releasing from used to available.
        self.wait_group.notify.notify_one();
        Ok(())
    }

    fn find(&self, name: &str) -> Option<&Arc<ClusterState>> {
        self.busy
            .iter()
            .chain(self.available.iter())
            .find(|s| s.name == name)
    }
}

pub struct ClusterPool {
<<<<<<< Updated upstream
    groups: RwLock<HashMap<String, ClusterGroup>>,
=======
    groups: ArcSwap<HashMap<String, RwLock<ClusterGroup>>>,
>>>>>>> Stashed changes
}

impl ClusterPool {
    pub fn new(config: PoolConfig) -> Arc<Self> {
        Arc::new(Self {
            groups: RwLock::new(build_groups(&config)),
        })
    }

    fn with_group<F, R>(&self, group: &str, f: F) -> Option<R>
    where
        F: FnOnce(&ClusterGroup) -> R,
    {
<<<<<<< Updated upstream
        let guard = self
            .groups
            .read()
            .expect("Failed to acquire read lock on the groups");
        let clusters = guard.get(group);
        clusters.map(f)
=======
        let groups = self.groups.load_full();
        let cluster_group = groups.get(group)?;
        let guard = cluster_group
            .read()
            .expect("Failed to acquire read lock on the groups");
        Some(f(&guard))
>>>>>>> Stashed changes
    }

    fn with_group_mut<F, R>(&self, group: &str, f: F) -> Option<R>
    where
        F: FnOnce(&mut ClusterGroup) -> R,
    {
<<<<<<< Updated upstream
        let mut guard = self
            .groups
            .write()
            .expect("Failed to acquire read lock on the groups");
        let clusters = guard.get_mut(group);
        clusters.map(f)
=======
        let groups = self.groups.load_full();
        let cluster_group = groups.get(group)?;
        let mut guard = cluster_group
            .write()
            .expect("Failed to acquire write lock on the groups");
        Some(f(&mut guard))
>>>>>>> Stashed changes
    }

    /// Admit one query to the least-loaded cluster of `group`, or fail fast with `Busy`.
    pub fn try_acquire(self: &Arc<Self>, group: &str) -> Result<Permit, AcquireError> {
        // Under write lock perform acuire of best cluster in the group.
        // We have to do whole operation under lock as it needs to be an atomic transaction.
        let Some(acquire_res) = self.with_group_mut(group, |clusters| clusters.try_acquire())
        else {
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
        self.with_group_mut(group, |cluster_group| cluster_group.release(cluster))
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
            cluster_group.admissions.get(cluster).map(|x| *x)
        })
        .unwrap_or_default()
        .unwrap_or_default()
    }

    /// Admin API: change a cluster's capacity at runtime.
    pub fn set_max_running(&self, group: &str, cluster: &str, max_running: u64) {
        self.with_group_mut(group, |cluster_group| {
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
        *self.groups.write().unwrap() = build_groups(&config);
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
        }); // ...we ignore the errors?
    }
}

fn build_groups(config: &PoolConfig) -> HashMap<String, RwLock<ClusterGroup>> {
    config
        .groups
        .iter()
        .map(|(group, clusters)| {
            let cluster_group = ClusterGroup::new(clusters);
            (group.clone(), RwLock::new(cluster_group))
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
