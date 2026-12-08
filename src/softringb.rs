//! `SoftRingBStream`: a `RingBStream` with synchronous parking waiters.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use crossbeam::queue::SegQueue;

use crate::ringb::{RingBStream, RINGB_PARK_TIMEOUT, RINGB_POLL_RETRIES};

/// Signal a parked reader only while more than this many are registered.
///
/// `0` means "signal as soon as anyone is waiting"; raise it to batch wakeups.
const SOFT_MAX_RINGB_WAITING_READ: usize = 0;

/// Signal a parked writer only while more than this many are registered.
const SOFT_MAX_RINGB_WAITING_WRITE: usize = 0;

/// Wake one waiter if enough waiters are registered.
fn notify_one(queue: &SegQueue<thread::Thread>, count: &AtomicUsize, soft_max: usize) {
    if count.load(Ordering::Acquire) <= soft_max {
        return;
    }

    if let Some(waiter) = queue.pop() {
        count.fetch_sub(1, Ordering::AcqRel);
        waiter.unpark();
    }
}

/// Poll readiness, then register in `queue` and park until it becomes ready.
///
/// Registering only after the fast spins keeps the uncontended path cheap. The
/// short park timeout bounds the wait if a notification is missed.
fn park_until<F: FnMut() -> bool>(
    mut ready: F,
    queue: &SegQueue<thread::Thread>,
    count: &AtomicUsize,
) {
    let current = thread::current();
    let mut spins = 0;
    let mut registered = false;

    loop {
        if ready() {
            return;
        }

        if spins < RINGB_POLL_RETRIES {
            spins += 1;
            std::hint::spin_loop();
            continue;
        }

        if !registered {
            // Push before counting so a committer never pops an entry that is
            // not reflected in the counter.
            queue.push(current.clone());
            count.fetch_add(1, Ordering::AcqRel);
            registered = true;
            continue;
        }

        thread::park_timeout(RINGB_PARK_TIMEOUT);
    }
}

/// A `RingBStream` with a synchronous parking wait for full/empty states.
///
/// `push` / `pop` drive the ring with the poll protocol. When a slot stays
/// unready after [`RINGB_POLL_RETRIES`], the caller registers its thread in the
/// matching `awaiting_*` queue and parks. Committers wake one registered thread
/// once the queue is above its soft threshold, and the short park timeout keeps
/// progress even if a notification is lost.
///
/// `try_push` / `try_pop` remain non-blocking so admission can fail fast.
pub struct SoftRingBStream<T, const N: usize> {
    stream: RingBStream<T, N>,
    awaiting_read: SegQueue<thread::Thread>,
    awaiting_write: SegQueue<thread::Thread>,
    awaiting_read_count: AtomicUsize,
    awaiting_write_count: AtomicUsize,
}

impl<T, const N: usize> Default for SoftRingBStream<T, N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, const N: usize> SoftRingBStream<T, N> {
    pub fn new() -> Self {
        Self {
            stream: RingBStream::new(),
            awaiting_read: SegQueue::new(),
            awaiting_write: SegQueue::new(),
            awaiting_read_count: AtomicUsize::new(0),
            awaiting_write_count: AtomicUsize::new(0),
        }
    }

    /// Push without waiting. Returns `false` when the ring is full.
    pub fn try_push(&self, value: T) -> bool {
        let pushed = self.stream.writer().try_push(value);
        if pushed {
            self.notify_readers();
        }
        pushed
    }

    /// Pop without waiting. Returns `None` when the ring is empty.
    pub fn try_pop(&self) -> Option<T> {
        let item = self.stream.reader().try_pop();
        if item.is_some() {
            self.notify_writers();
        }
        item
    }

    /// Push, waiting for space and then for an in-order commit.
    pub fn push(&self, value: T) {
        let mut writer = self.stream.writer();
        unsafe {
            let pos = writer.ringb_write_pos.poll_begin_write();
            park_until(
                || writer.ringb_write_pos.poll_write_ready(),
                &self.awaiting_write,
                &self.awaiting_write_count,
            );
            *self.stream.data.get_at(pos) = Some(value);
            park_until(
                || writer.ringb_write_pos.poll_commit_write(),
                &self.awaiting_write,
                &self.awaiting_write_count,
            );
        }
        self.notify_readers();
    }

    /// Pop, waiting for data and then for an in-order commit.
    pub fn pop(&self) -> T {
        let mut reader = self.stream.reader();
        unsafe {
            let pos = reader.ringb_read_pos.poll_begin_read();
            park_until(
                || reader.ringb_read_pos.poll_read_ready(),
                &self.awaiting_read,
                &self.awaiting_read_count,
            );
            let item = self
                .stream
                .data
                .get_at(pos)
                .take()
                .expect("ring buffer slot is empty");
            park_until(
                || reader.ringb_read_pos.poll_commit_read(),
                &self.awaiting_read,
                &self.awaiting_read_count,
            );
            self.notify_writers();
            item
        }
    }

    fn notify_readers(&self) {
        notify_one(
            &self.awaiting_read,
            &self.awaiting_read_count,
            SOFT_MAX_RINGB_WAITING_READ,
        );
    }

    fn notify_writers(&self) {
        notify_one(
            &self.awaiting_write,
            &self.awaiting_write_count,
            SOFT_MAX_RINGB_WAITING_WRITE,
        );
    }
}
