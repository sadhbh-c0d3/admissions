//! Cluster admission control for a SQL gateway.
//!
//! A gateway fronts several *groups* of engine clusters (Trino, StarRocks, ...).
//! Every incoming query must be admitted to one cluster of its target group
//! before it is forwarded, and each cluster accepts at most `max_running`
//! concurrent queries. The gateway handles thousands of queries per second,
//! so `try_acquire` sits on the hot path of every request.
//!
//! See README.md for the tasks.

use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicIsize, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use crossbeam::queue::SegQueue;
use tokio::sync::Notify;
use tokio::time::{sleep_until, Instant};

#[cfg(feature = "profile")]
macro_rules! timed {
    ($counter:ident, $body:block) => {{
        let __start = std::time::Instant::now();
        let __result = $body;
        crate::prof::record(crate::prof::$counter, __start.elapsed().as_nanos() as u64);
        __result
    }};
}

#[cfg(not(feature = "profile"))]
macro_rules! timed {
    ($counter:ident, $body:block) => {
        $body
    };
}

#[cfg(feature = "profile")]
macro_rules! count {
    ($counter:ident) => {
        crate::prof::inc(crate::prof::$counter);
    };
}

#[cfg(not(feature = "profile"))]
macro_rules! count {
    ($counter:ident) => {};
}

/// Counters used by `cargo run --release --features profile --example profile`.
///
/// Each thread accumulates into a thread-local array and flushes it into the
/// global counters when the thread exits. This avoids a contended atomic RMW on
/// every measurement, which otherwise costs more than the code being measured.
/// `print` also flushes the calling thread, so it only sees threads that have
/// already exited; drop worker threads/runtimes before printing.
///
/// The `timed!` and `count!` macros compile to no-ops unless the `profile`
/// feature is enabled, so these stay at zero in normal builds and there is no
/// `Instant::now()` on the hot path.
pub mod prof {
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicU64, Ordering};

    macro_rules! define_counters {
        ($($name:ident),* $(,)?) => {
            define_counters!(@index 0; $($name),*);
        };
        (@index $index:expr; $name:ident $(, $rest:ident)*) => {
            pub const $name: usize = $index;
            define_counters!(@index $index + 1; $($rest),*);
        };
        (@index $index:expr;) => {
            pub const COUNT: usize = $index;
        };
    }

    define_counters!(
        ACQUIRES,
        RELEASES,
        LOOKUP_NS,
        QUEUE_POP_NS,
        SCAN_NS,
        ADMIT_NS,
        ENQUEUE_NS,
        RELEASE_NS,
        NOTIFY_NS,
        NOTIFY_POP_NS,
        NOTIFY_SIGNAL_NS,
        NOTIFY_CALLS,
        NOTIFY_SIGNALS,
        WAITER_STARTS,
        WAITER_RETRIES,
        WAIT_PUSH_NS,
        WAIT_REGISTER_NS,
        WAIT_RETRY_NS,
        WAIT_SELECT_NS,
        WAIT_WAKEUPS,
        TIMEOUTS,
    );

    static GLOBALS: [AtomicU64; COUNT] = [const { AtomicU64::new(0) }; COUNT];

    struct Local(RefCell<[u64; COUNT]>);

    impl Drop for Local {
        fn drop(&mut self) {
            let values = self.0.get_mut();
            for (index, &value) in values.iter().enumerate() {
                if value != 0 {
                    GLOBALS[index].fetch_add(value, Ordering::Relaxed);
                }
            }
        }
    }

    thread_local! {
        static LOCAL: Local = const { Local(RefCell::new([0; COUNT])) };
    }

    #[inline]
    pub fn record(counter: usize, ns: u64) {
        LOCAL.with(|local| {
            let mut values = local.0.borrow_mut();
            values[counter] = values[counter].wrapping_add(ns);
        });
    }

    #[inline]
    pub fn inc(counter: usize) {
        record(counter, 1);
    }

    fn load(counter: usize) -> u64 {
        GLOBALS[counter].load(Ordering::Relaxed)
    }

    fn flush_current_thread() {
        LOCAL.with(|local| {
            let mut values = local.0.borrow_mut();
            for (index, value) in values.iter_mut().enumerate() {
                if *value != 0 {
                    GLOBALS[index].fetch_add(*value, Ordering::Relaxed);
                    *value = 0;
                }
            }
        });
    }

    pub fn enabled() -> bool {
        cfg!(feature = "profile")
    }

    pub fn reset() {
        for counter in &GLOBALS {
            counter.store(0, Ordering::Relaxed);
        }
        LOCAL.with(|local| *local.0.borrow_mut() = [0; COUNT]);
    }

    fn ms(ns: u64) -> f64 {
        ns as f64 / 1_000_000.0
    }

    fn per_op(ns: u64, ops: u64) -> f64 {
        if ops == 0 {
            0.0
        } else {
            ns as f64 / ops as f64
        }
    }

    pub fn print(label: &str) {
        if !enabled() {
            println!("{label}: profiling disabled (run with --features profile)");
            return;
        }

        flush_current_thread();

        let acquires = load(ACQUIRES);
        let notifies = load(NOTIFY_CALLS);
        let starts = load(WAITER_STARTS);
        let retries = load(WAITER_RETRIES);

        println!("\n=== {label} ===");
        println!(
            "acquires: {acquires}  releases: {}  (profiling build: timings are inflated)",
            load(RELEASES)
        );

        for (name, counter) in [
            ("lookup", LOOKUP_NS),
            ("queue pop", QUEUE_POP_NS),
            ("scan fallback", SCAN_NS),
            ("atomic admit", ADMIT_NS),
            ("enqueue", ENQUEUE_NS),
            ("atomic release", RELEASE_NS),
        ] {
            let ns = load(counter);
            println!(
                "  {name:<14} {:>9.1} ms  {:>7.1} ns/acquire",
                ms(ns),
                per_op(ns, acquires),
            );
        }

        println!("notify: {notifies} calls, {} signals", load(NOTIFY_SIGNALS));
        for (name, counter) in [
            ("notify total", NOTIFY_NS),
            ("  queue pop", NOTIFY_POP_NS),
            ("  signal", NOTIFY_SIGNAL_NS),
        ] {
            let ns = load(counter);
            println!(
                "  {name:<14} {:>9.1} ms  {:>7.1} ns/call",
                ms(ns),
                per_op(ns, notifies),
            );
        }

        println!(
            "waiters: {starts} starts, {} retries, {} wakeups, {} timeouts",
            load(WAITER_RETRIES),
            load(WAIT_WAKEUPS),
            load(TIMEOUTS),
        );
        for (name, counter, ops) in [
            ("register", WAIT_REGISTER_NS, starts),
            ("queue push", WAIT_PUSH_NS, retries),
            ("recheck", WAIT_RETRY_NS, retries),
        ] {
            let ns = load(counter);
            println!(
                "  {name:<14} {:>9.1} ms  {:>7.1} ns/op",
                ms(ns),
                per_op(ns, ops),
            );
        }
        println!(
            "  select wait     {:>9.1} ms  (wall time blocked)",
            ms(load(WAIT_SELECT_NS)),
        );
    }
}

#[cfg_attr(
    not(any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "arm64ec",
        target_arch = "powerpc64",
        target_arch = "arm",
        target_arch = "mips",
        target_arch = "mips32r6",
        target_arch = "mips64",
        target_arch = "mips64r6",
        target_arch = "sparc",
        target_arch = "hexagon",
        target_arch = "m68k",
        target_arch = "s390x",
    )),
    repr(align(64))
)]
#[repr(C)]
pub struct RingB<const N: usize> {
    next_write_pos: AtomicIsize,
    last_write_pos: AtomicIsize,
    next_read_pos: AtomicIsize,
    last_read_pos: AtomicIsize,
}

impl<const N: usize> RingB<N> {
    pub fn new() -> Self {
        Self {
            next_write_pos: AtomicIsize::new(-1),
            last_write_pos: AtomicIsize::new(-1),
            next_read_pos: AtomicIsize::new(-1),
            last_read_pos: AtomicIsize::new(-1),
        }
    }
}

pub struct RingBWritePos<const N: usize> {
    ringb: *mut RingB<N>,
    current_write_pos: isize,
}

impl<const N: usize> RingBWritePos<N> {
    pub unsafe fn new(ringb: *mut RingB<N>) -> Self {
        Self {
            ringb,
            current_write_pos: -1,
        }
    }

    pub unsafe fn available_write(&self) -> isize {
        usize::cast_signed(N).unchecked_add(
            (*self.ringb)
                .last_read_pos
                .load(Ordering::Acquire)
                .unchecked_sub(self.current_write_pos)
                .unchecked_add(1),
        )
    }

    pub unsafe fn begin_write(&mut self) -> isize {
        self.current_write_pos = (*self.ringb)
            .next_write_pos
            .fetch_add(1, Ordering::Release)
            .unchecked_add(1);
        while self.available_write() < 1 {}
        let buffer_pos = self.current_write_pos & usize::cast_signed(N).unchecked_sub(1);
        buffer_pos
    }

    /// Reserve a write slot without waiting for space.
    ///
    /// Returns `None` when the ring is full.
    pub unsafe fn try_begin_write(&mut self) -> Option<isize> {
        loop {
            let next = (*self.ringb).next_write_pos.load(Ordering::Acquire);
            self.current_write_pos = next.unchecked_add(1);

            if self.available_write() < 1 {
                return None;
            }

            if (*self.ringb)
                .next_write_pos
                .compare_exchange(
                    next,
                    self.current_write_pos,
                    Ordering::Release,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                let buffer_pos = self.current_write_pos & usize::cast_signed(N).unchecked_sub(1);
                return Some(buffer_pos);
            }
        }
    }

    pub unsafe fn commit_write(&mut self) {
        let last_write_pos = self.current_write_pos.unchecked_sub(1);
        while (*self.ringb)
            .last_write_pos
            .compare_exchange(
                last_write_pos,
                last_write_pos.unchecked_add(1),
                Ordering::Release,
                Ordering::Acquire,
            )
            .is_err()
        {}
    }
}

pub struct RingBReadPos<const N: usize> {
    ringb: *mut RingB<N>,
    current_read_pos: isize,
}

impl<const N: usize> RingBReadPos<N> {
    pub fn new(ringb: *mut RingB<N>) -> Self {
        Self {
            ringb,
            current_read_pos: -1,
        }
    }

    pub unsafe fn available_read(&self) -> isize {
        (*self.ringb)
            .last_write_pos
            .load(Ordering::Acquire)
            .unchecked_sub(self.current_read_pos)
            .unchecked_add(1)
    }

    pub unsafe fn begin_read(&mut self) -> isize {
        self.current_read_pos = (*self.ringb)
            .next_read_pos
            .fetch_add(1, Ordering::Release)
            .unchecked_add(1);
        while self.available_read() < 1 {}
        let buffer_pos = self.current_read_pos & usize::cast_signed(N).unchecked_sub(1);
        buffer_pos
    }

    /// Reserve a read slot without waiting for data.
    ///
    /// Returns `None` when the ring is empty.
    pub unsafe fn try_begin_read(&mut self) -> Option<isize> {
        loop {
            let next = (*self.ringb).next_read_pos.load(Ordering::Acquire);
            self.current_read_pos = next.unchecked_add(1);

            if self.available_read() < 1 {
                return None;
            }

            if (*self.ringb)
                .next_read_pos
                .compare_exchange(
                    next,
                    self.current_read_pos,
                    Ordering::Release,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                let buffer_pos = self.current_read_pos & usize::cast_signed(N).unchecked_sub(1);
                return Some(buffer_pos);
            }
        }
    }

    pub unsafe fn commit_read(&mut self) {
        let last_read_pos = self.current_read_pos - 1;
        while (*self.ringb)
            .last_read_pos
            .compare_exchange(
                last_read_pos,
                last_read_pos + 1,
                Ordering::Release,
                Ordering::Acquire,
            )
            .is_err()
        {}
    }
}

/// Maximum number of live reader + writer handles on one stream.
///
/// Creating more yields until an existing handle is dropped. This bounds the
/// number of threads touching a single ring at once; it is not a fairness
/// guarantee.
pub const MAX_PARALLELISM: usize = 16;

/// Reserve one slot in `own`, waiting while the combined count is at the limit.
fn acquire_handle(own: &AtomicUsize, other: &AtomicUsize) {
    loop {
        let own_count = own.load(Ordering::Acquire);
        let other_count = other.load(Ordering::Acquire);

        if own_count.saturating_add(other_count) >= MAX_PARALLELISM {
            std::thread::yield_now();
            continue;
        }

        if own
            .compare_exchange_weak(
                own_count,
                own_count + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            continue;
        }

        // The other counter can move between the loads above and our CAS. If
        // the combined count overshot, undo our reservation and wait.
        if own
            .load(Ordering::Acquire)
            .saturating_add(other.load(Ordering::Acquire))
            > MAX_PARALLELISM
        {
            own.fetch_sub(1, Ordering::AcqRel);
            std::thread::yield_now();
            continue;
        }

        return;
    }
}

pub struct RingBStreamData<T, const N: usize> {
    ringb: UnsafeCell<RingB<N>>,
    data: UnsafeCell<[Option<T>; N]>,
    reader_count: AtomicUsize,
    writer_count: AtomicUsize,
}

impl<T, const N: usize> RingBStreamData<T, N> {
    pub fn new() -> Self {
        Self {
            ringb: UnsafeCell::new(RingB::new()),
            data: UnsafeCell::new(std::array::from_fn(|_| None)),
            reader_count: AtomicUsize::new(0),
            writer_count: AtomicUsize::new(0),
        }
    }

    /// Reserve a reader slot, waiting while `MAX_PARALLELISM` handles are alive.
    fn acquire_reader(&self) {
        acquire_handle(&self.reader_count, &self.writer_count);
    }

    /// Reserve a writer slot, waiting while `MAX_PARALLELISM` handles are alive.
    fn acquire_writer(&self) {
        acquire_handle(&self.writer_count, &self.reader_count);
    }

    fn release_reader(&self) {
        self.reader_count.fetch_sub(1, Ordering::AcqRel);
    }

    fn release_writer(&self) {
        self.writer_count.fetch_sub(1, Ordering::AcqRel);
    }

    pub unsafe fn get_ringb(&self) -> *mut RingB<N> {
        self.ringb.get()
    }

    #[allow(clippy::mut_from_ref)]
    pub unsafe fn get_at(&self, index: isize) -> &mut Option<T> {
        let ptr = self.data.get();
        &mut (*ptr)[isize::cast_unsigned(index)]
    }
}

pub struct RingBStream<T, const N: usize> {
    data: Arc<RingBStreamData<T, N>>,
}

pub struct RingBStreamReader<'a, T, const N: usize> {
    ringb_read_pos: RingBReadPos<N>,
    data: &'a RingBStreamData<T, N>,
}

pub struct RingBStreamWriter<'a, T, const N: usize> {
    ringb_write_pos: RingBWritePos<N>,
    data: &'a RingBStreamData<T, N>,
}

impl<T, const N: usize> Clone for RingBStream<T, N> {
    fn clone(&self) -> Self {
        Self {
            data: Arc::clone(&self.data),
        }
    }
}

// SAFETY: `RingBStream` only shares the ring state. Reader and writer handles
// are created and used on one thread, so they are intentionally not `Send`.
// `&RingBStream` can be shared: every `reader()`/`writer()` gets its own cursor,
// and the ring protocol hands each slot to one thread at a time. `T: Send` is
// required because a value moves from a writer thread to a reader thread.
unsafe impl<T: Send, const N: usize> Send for RingBStream<T, N> {}
unsafe impl<T: Send, const N: usize> Sync for RingBStream<T, N> {}

impl<T, const N: usize> RingBStream<T, N> {
    pub fn new() -> Self {
        Self {
            data: Arc::new(RingBStreamData::new()),
        }
    }

    pub fn reader<'a>(&'a self) -> RingBStreamReader<'a, T, N> {
        RingBStreamReader::new(&self.data)
    }

    pub fn writer<'a>(&'a self) -> RingBStreamWriter<'a, T, N> {
        RingBStreamWriter::new(&self.data)
    }

    /// Number of reader handles currently alive on this stream.
    pub fn reader_count(&self) -> usize {
        self.data.reader_count.load(Ordering::Relaxed)
    }

    /// Number of writer handles currently alive on this stream.
    pub fn writer_count(&self) -> usize {
        self.data.writer_count.load(Ordering::Relaxed)
    }
}

impl<'a, T, const N: usize> RingBStreamReader<'a, T, N> {
    fn new(data: &'a RingBStreamData<T, N>) -> Self {
        data.acquire_reader();
        unsafe {
            Self {
                ringb_read_pos: RingBReadPos::new(data.get_ringb()),
                data,
            }
        }
    }

    pub fn pop(&mut self) -> T {
        unsafe {
            let pos = self.ringb_read_pos.begin_read();
            let item = self
                .data
                .get_at(pos)
                .take()
                .expect("ring buffer slot is empty");
            self.ringb_read_pos.commit_read();
            item
        }
    }

    /// Pop without waiting. Returns `None` when the ring is empty.
    pub fn try_pop(&mut self) -> Option<T> {
        unsafe {
            let pos = self.ringb_read_pos.try_begin_read()?;
            let item = self
                .data
                .get_at(pos)
                .take()
                .expect("ring buffer slot is empty");
            self.ringb_read_pos.commit_read();
            Some(item)
        }
    }
}

impl<T, const N: usize> Drop for RingBStreamReader<'_, T, N> {
    fn drop(&mut self) {
        self.data.release_reader();
    }
}

impl<'a, T, const N: usize> RingBStreamWriter<'a, T, N> {
    fn new(data: &'a RingBStreamData<T, N>) -> Self {
        data.acquire_writer();
        unsafe {
            Self {
                ringb_write_pos: RingBWritePos::new(data.get_ringb()),
                data,
            }
        }
    }

    pub fn push(&mut self, value: T) {
        unsafe {
            let pos = self.ringb_write_pos.begin_write();
            *self.data.get_at(pos) = Some(value);
            self.ringb_write_pos.commit_write();
        }
    }

    /// Push without waiting. Returns `false` when the ring is full.
    pub fn try_push(&mut self, value: T) -> bool {
        unsafe {
            let Some(pos) = self.ringb_write_pos.try_begin_write() else {
                return false;
            };
            *self.data.get_at(pos) = Some(value);
            self.ringb_write_pos.commit_write();
            true
        }
    }
}

impl<T, const N: usize> Drop for RingBStreamWriter<'_, T, N> {
    fn drop(&mut self) {
        self.data.release_writer();
    }
}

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
    fn try_admit(&self) -> Option<(u64, u64)> {
        // Snapshot the limit once so the admission bound and the caller's
        // capacity-band decision use the same value, and so the CAS loop never
        // reloads an atomic on a retry.
        let max_running = self.max_running.load(Ordering::Relaxed);
        let previous = self
            .running
            .fetch_update(Ordering::SeqCst, Ordering::Relaxed, |current| {
                if current < max_running {
                    Some(current + 1)
                } else {
                    None
                }
            })
            .ok()
            .map(|previous| {
                self.admissions.fetch_add(1, Ordering::Relaxed);
                previous
            })?;
        Some((previous + 1, max_running))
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
        count!(NOTIFY_CALLS);
        timed!(NOTIFY_NS, {
            self.notify_one_inner();
        });
    }

    fn notify_one_inner(&self) {
        while let Some(waiter) = timed!(NOTIFY_POP_NS, { self.queue.pop() }) {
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
                timed!(NOTIFY_SIGNAL_NS, {
                    waiter.notify.notify_one();
                });
                count!(NOTIFY_SIGNALS);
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

/// Per-group cluster queues are fixed-capacity ring buffers. The capacity must
/// be a power of two. Entries beyond it are dropped, and the empty-queue scan
/// still finds clusters with free capacity.
const CLUSTER_QUEUE_CAPACITY: usize = 256;

struct ClusterGroup {
    clusters: HashMap<String, Arc<Cluster>>,
    /// Clusters with more than 50% of their capacity free.
    available: RingBStream<Arc<Cluster>, CLUSTER_QUEUE_CAPACITY>,
    /// Clusters with at most 50% of their capacity free, but not full.
    ready: RingBStream<Arc<Cluster>, CLUSTER_QUEUE_CAPACITY>,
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

        // Normally there is at most one entry per cluster. The empty-queue scan
        // can briefly enqueue a cluster a second time under heavy contention, so
        // the ring has headroom; `enqueue_by_capacity` drops a push when full.

        let group = Self {
            clusters,
            available: RingBStream::new(),
            ready: RingBStream::new(),
            awaiter,
        };

        for cluster in group.clusters.values() {
            group.enqueue_by_capacity(cluster, cluster.running(), cluster.max_running());
        }

        group
    }

    /// Condition 1: high-capacity clusters go to `available`, the rest to
    /// `ready`. A full cluster is not queued at all.
    fn enqueue_by_capacity(&self, cluster: &Arc<Cluster>, running: u64, max_running: u64) {
        let capacity = max_running.saturating_sub(running);
        if capacity == 0 {
            return;
        }

        // Non-blocking: a full ring drops this entry. The empty-queue scan
        // still finds clusters with free capacity.
        if capacity > max_running / 2 {
            let _ = self.available.writer().try_push(Arc::clone(cluster));
        } else {
            let _ = self.ready.writer().try_push(Arc::clone(cluster));
        }
    }

    fn try_admit(&self, cluster: &Arc<Cluster>) -> Option<String> {
        let (running_after, max_running) = timed!(ADMIT_NS, { cluster.try_admit() })?;
        timed!(ENQUEUE_NS, {
            self.enqueue_by_capacity(cluster, running_after, max_running);
        });
        Some(cluster.name.clone())
    }

    fn try_acquire(&self) -> Result<(Arc<Cluster>, String), AcquireError> {
        loop {
            // Non-blocking: the admission path must not idle on an empty ring.
            if let Some(cluster) = timed!(QUEUE_POP_NS, { self.available.reader().try_pop() }) {
                if let Some(name) = self.try_admit(&cluster) {
                    return Ok((cluster, name));
                }

                // A capacity cut or a reload can leave an entry in the queue
                // for a cluster that is now full. Drop it and try the next one.
                continue;
            }

            // `available` is empty: rotate through `ready`, reclassifying each
            // cluster after the admission.
            while let Some(cluster) = timed!(QUEUE_POP_NS, { self.ready.reader().try_pop() }) {
                if let Some(name) = self.try_admit(&cluster) {
                    return Ok((cluster, name));
                }
            }

            // Both queues are empty. That normally means the group is full, but
            // it is also briefly true while another thread has popped the only
            // entry and is about to put it back. Scan the clusters so we don't
            // report `Busy` while capacity is actually free.
            if let Some((cluster, name)) = timed!(SCAN_NS, { self.try_scan() }) {
                return Ok((cluster, name));
            }

            return Err(AcquireError::Busy);
        }
    }

    fn try_scan(&self) -> Option<(Arc<Cluster>, String)> {
        for cluster in self.clusters.values() {
            if let Some(name) = self.try_admit(cluster) {
                return Some((Arc::clone(cluster), name));
            }
        }
        None
    }

    fn release(&self, cluster: &Arc<Cluster>, awaiter: &ClusterGroupAwaiter) {
        count!(RELEASES);
        let released = timed!(RELEASE_NS, { cluster.try_release() });
        if let Some(running_before) = released {
            // Only the release that takes the cluster from full to not-full
            // has to re-queue it; otherwise it is already in one of the queues.
            let max_running = cluster.max_running();
            if running_before == max_running {
                timed!(ENQUEUE_NS, {
                    self.enqueue_by_capacity(
                        cluster,
                        running_before.saturating_sub(1),
                        max_running,
                    );
                });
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
        count!(ACQUIRES);
        let groups = timed!(LOOKUP_NS, { self.groups.load_full() });
        let Some(cluster_group) = groups.get(group) else {
            return Err(AcquireError::UnknownGroup);
        };

        let (cluster, name) = cluster_group.try_acquire()?;
        Ok(Permit {
            cluster,
            name,
            awaiter: Arc::clone(&cluster_group.awaiter),
            group: Arc::clone(cluster_group),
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

        count!(WAITER_STARTS);
        let waiter = Arc::new(Waiter::new());
        let guard = timed!(WAIT_REGISTER_NS, {
            awaiter.begin_waiting(Arc::clone(&waiter))
        });
        let deadline = Instant::now() + wait;

        loop {
            // Register before checking capacity. Creating `notified` before the
            // check ensures a release between check and `select!` is retained by
            // Tokio's `Notify` permit.
            timed!(WAIT_PUSH_NS, {
                awaiter.queue.push(Arc::clone(&waiter));
            });
            let notified = waiter.notify.notified();

            count!(WAITER_RETRIES);
            let attempt = timed!(WAIT_RETRY_NS, { self.try_acquire(group) });
            match attempt {
                Ok(permit) => {
                    guard.complete();
                    return Ok(permit);
                }
                Err(AcquireError::Busy) => {}
                Err(err) => return Err(err),
            }

            #[cfg(feature = "profile")]
            let wait_start = std::time::Instant::now();

            tokio::select! {
                _ = sleep_until(deadline) => {
                    count!(TIMEOUTS);
                    return Err(AcquireError::Timeout);
                }
                _ = notified => {
                    #[cfg(feature = "profile")]
                    crate::prof::record(
                        crate::prof::WAIT_SELECT_NS,
                        wait_start.elapsed().as_nanos() as u64,
                    );
                    count!(WAIT_WAKEUPS);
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
                    cluster_group.enqueue_by_capacity(cluster, running, max_running);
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
                    cluster_group.enqueue_by_capacity(cluster, target, max_running);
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
