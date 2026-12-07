//! Cluster admission control for a SQL gateway.
//!
//! A gateway fronts several *groups* of engine clusters (Trino, StarRocks, ...).
//! Every incoming query must be admitted to one cluster of its target group
//! before it is forwarded, and each cluster accepts at most `max_running`
//! concurrent queries. The gateway handles thousands of queries per second,
//! so `try_acquire` sits on the hot path of every request.
//!
//! See README.md for the tasks.

use std::clone;
use std::collections::HashMap;
use std::future::Future;
use std::os::raw::c_ulong;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use crossbeam::queue::SegQueue;
use tokio::sync::Notify;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterConfig {
    pub name: String,
    pub max_running: u64,
}

impl ClusterConfig {
    pub fn new(_name: impl Into<String>, _max_running: u64) -> Self {
        todo!()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PoolConfig {
    pub groups: HashMap<String, Vec<ClusterConfig>>,
}

impl PoolConfig {
    pub fn group(self, _name: impl Into<String>, _clusters: Vec<ClusterConfig>) -> Self {
        todo!()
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
    max_running: u64,
    admissions: u64,
    releases: u64,
}

impl Cluster {
    fn from_config(config: &ClusterConfig) -> Self {
        Self {
            max_running: config.max_running,
            admissions: 0,
            releases: 0,
        }
    }
}

#[derive(Default)]
struct ClusterGroupAwaiter {
    queue: SegQueue<Notify>,
}

impl ClusterGroupAwaiter {}

#[derive(Default)]
struct ClusterGroup {
    clusters: HashMap<String, Arc<parking_lot::RwLock<Cluster>>>,
    available: SegQueue<Arc<parking_lot::RwLock<Cluster>>>,
    awaiter: Arc<ClusterGroupAwaiter>,
}

impl ClusterGroup {
    fn from_config(config: &Vec<ClusterConfig>) -> Self {
        let clusters: Vec<_> = config.iter().map(|c| {
                (
                    c.name.to_owned(),
                    Arc::new(parking_lot::RwLock::new(Cluster::from_config(c))),
                )
            }).collect();
        let mut available = SegQueue::new();
        for (_, c) in clusters.iter() {
            available.push_mut(c.clone());
        }
        Self {
            clusters: HashMap::from_iter(clusters),
            available,
            awaiter: Arc::new(ClusterGroupAwaiter::default()),
        }
    }
}

pub struct ClusterPool {
    groups: ArcSwap<HashMap<String, ClusterGroup>>,
}

impl ClusterPool {
    pub fn new(config: PoolConfig) -> Arc<Self> {
        Arc::new(Self {
            groups: ArcSwap::from_pointee(HashMap::from_iter(
                config
                    .groups
                    .iter()
                    .map(|(name, g)| (name.to_owned(), ClusterGroup::from_config(g))),
            )),
        })
    }

    /// Admit one query to the least-loaded cluster of `group`, or fail fast with `Busy`.
    pub fn try_acquire(self: &Arc<Self>, _group: &str) -> Result<Permit, AcquireError> {
        todo!()
    }

    /// Part 3: like `try_acquire`, but wait up to `wait` for a slot to free up.
    pub async fn acquire_timeout(
        self: &Arc<Self>,
        _group: &str,
        _wait: Duration,
    ) -> Result<Permit, AcquireError> {
        todo!()
    }

    /// Current running count for a cluster, or `None` if it is not in the current config.
    pub fn running(&self, _group: &str, _cluster: &str) -> Option<u64> {
        todo!()
    }

    /// Number of callers currently waiting inside `acquire_timeout` for `group`.
    pub fn queued(&self, _group: &str) -> u64 {
        todo!()
    }

    /// Total queries ever admitted to a cluster (a metric scraped by Prometheus).
    pub fn admissions(&self, _group: &str, _cluster: &str) -> u64 {
        todo!()
    }

    /// Admin API: change a cluster's capacity at runtime.
    pub fn set_max_running(&self, _group: &str, _cluster: &str, _max_running: u64) {
        todo!()
    }

    /// Bonus: swap in a new config while queries are in flight.
    ///
    /// A cluster keeps its identity across reloads by (group, name). Clusters removed
    /// from the config take no new queries; clusters added to it take traffic at once.
    pub fn reload(&self, _config: PoolConfig) {
        todo!()
    }

    /// Bonus: correct a cluster's running counter against the engine's own count.
    /// `fetch` asks the engine how many queries it is running; it is slow.
    pub async fn reconcile<F, Fut>(&self, _group: &str, _cluster: &str, _fetch: F)
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = u64>,
    {
        todo!()
    }
}

/// Proof of admission. The holder may run one query on `cluster()`.
pub struct Permit;

impl Permit {
    pub fn cluster(&self) -> &str {
        todo!()
    }

    /// Give the slot back once the query has finished.
    pub fn release(self) {
        todo!()
    }
}
