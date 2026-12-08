//! `RingB` ring buffer and `RingBStream` queue.
//!
//! Port of the synchronous and polling protocols from `ntringb.h`.

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

/// Readiness polls before a blocking ring waiter parks.
pub(crate) const RINGB_POLL_RETRIES: usize = 64;

/// Time a parked ring waiter sleeps before rechecking readiness.
pub(crate) const RINGB_PARK_TIMEOUT: Duration = Duration::from_nanos(500);

/// Spin politely while a ring slot is not ready, then park briefly.
fn spin_until(mut ready: impl FnMut() -> bool) {
    let mut spins = 0;
    while !ready() {
        if spins < RINGB_POLL_RETRIES {
            spins += 1;
            std::hint::spin_loop();
        } else {
            spins = 0;
            thread::sleep(RINGB_PARK_TIMEOUT);
        }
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

    /// Reserve a write slot without waiting, like `ntringb_poll_begin_write`.
    ///
    /// Poll [`Self::poll_write_ready`] before writing into the returned slot,
    /// then [`Self::poll_commit_write`] once the value is in place. A reserved
    /// slot must be committed eventually or it stalls the ring.
    pub unsafe fn poll_begin_write(&mut self) -> isize {
        self.current_write_pos = (*self.ringb)
            .next_write_pos
            .fetch_add(1, Ordering::Release)
            .unchecked_add(1);
        self.current_write_pos & usize::cast_signed(N).unchecked_sub(1)
    }

    /// Return whether the reserved write slot is free to overwrite.
    pub unsafe fn poll_write_ready(&self) -> bool {
        self.available_write() > 0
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

    /// Try to commit the reserved write once, like `ntringb_poll_commit_write`.
    ///
    /// Returns `false` while an earlier writer has not committed; retry later.
    pub unsafe fn poll_commit_write(&mut self) -> bool {
        let last_write_pos = self.current_write_pos.unchecked_sub(1);
        (*self.ringb)
            .last_write_pos
            .compare_exchange(
                last_write_pos,
                last_write_pos.unchecked_add(1),
                Ordering::Release,
                Ordering::Acquire,
            )
            .is_ok()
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

    /// Reserve a read slot without waiting, like `ntringb_poll_begin_read`.
    ///
    /// Poll [`Self::poll_read_ready`] before reading from the returned slot,
    /// then [`Self::poll_commit_read`] once the value is taken. A reserved slot
    /// must be committed eventually or it stalls the ring.
    pub unsafe fn poll_begin_read(&mut self) -> isize {
        self.current_read_pos = (*self.ringb)
            .next_read_pos
            .fetch_add(1, Ordering::Release)
            .unchecked_add(1);
        self.current_read_pos & usize::cast_signed(N).unchecked_sub(1)
    }

    /// Return whether the reserved read slot holds a committed value.
    pub unsafe fn poll_read_ready(&self) -> bool {
        self.available_read() > 0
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

    /// Try to commit the reserved read once, like `ntringb_poll_commit_read`.
    ///
    /// Returns `false` while an earlier reader has not committed; retry later.
    pub unsafe fn poll_commit_read(&mut self) -> bool {
        let last_read_pos = self.current_read_pos.unchecked_sub(1);
        (*self.ringb)
            .last_read_pos
            .compare_exchange(
                last_read_pos,
                last_read_pos.unchecked_add(1),
                Ordering::Release,
                Ordering::Acquire,
            )
            .is_ok()
    }
}

pub struct RingBStreamData<T, const N: usize> {
    ringb: UnsafeCell<RingB<N>>,
    data: UnsafeCell<[Option<T>; N]>,
}

impl<T, const N: usize> RingBStreamData<T, N> {
    pub fn new() -> Self {
        Self {
            ringb: UnsafeCell::new(RingB::new()),
            data: UnsafeCell::new(std::array::from_fn(|_| None)),
        }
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
    pub(crate) data: Arc<RingBStreamData<T, N>>,
}

pub struct RingBStreamReader<'a, T, const N: usize> {
    pub(crate) ringb_read_pos: RingBReadPos<N>,
    pub(crate) data: &'a RingBStreamData<T, N>,
}

pub struct RingBStreamWriter<'a, T, const N: usize> {
    pub(crate) ringb_write_pos: RingBWritePos<N>,
    pub(crate) data: &'a RingBStreamData<T, N>,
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
}

impl<'a, T, const N: usize> RingBStreamReader<'a, T, N> {
    fn new(data: &'a RingBStreamData<T, N>) -> Self {
        unsafe {
            Self {
                ringb_read_pos: RingBReadPos::new(data.get_ringb()),
                data,
            }
        }
    }

    pub fn pop(&mut self) -> T {
        unsafe {
            let pos = self.ringb_read_pos.poll_begin_read();
            spin_until(|| self.ringb_read_pos.poll_read_ready());
            let item = self
                .data
                .get_at(pos)
                .take()
                .expect("ring buffer slot is empty");
            spin_until(|| self.ringb_read_pos.poll_commit_read());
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

impl<'a, T, const N: usize> RingBStreamWriter<'a, T, N> {
    fn new(data: &'a RingBStreamData<T, N>) -> Self {
        unsafe {
            Self {
                ringb_write_pos: RingBWritePos::new(data.get_ringb()),
                data,
            }
        }
    }

    pub fn push(&mut self, value: T) {
        unsafe {
            let pos = self.ringb_write_pos.poll_begin_write();
            spin_until(|| self.ringb_write_pos.poll_write_ready());
            *self.data.get_at(pos) = Some(value);
            spin_until(|| self.ringb_write_pos.poll_commit_write());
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
