//! Raw queue microbenchmark for the admission hot path.
//!
//! Compares `ArrayQueue` and `SegQueue` doing pop+push on one shared queue with
//! the same 8-thread contention the benchmark sees. Run with:
//!
//! ```text
//! cargo run --release --example queue_micro
//! ```

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use crossbeam::queue::{ArrayQueue, SegQueue};

const THREADS: usize = 8;
const PRELOAD: usize = 8;
const SECONDS: u64 = 2;

fn main() {
    for (name, ops) in [("ArrayQueue", run_array()), ("SegQueue", run_seg())] {
        println!(
            "{name:<12} {:>8.2} Mops/s",
            ops as f64 / SECONDS as f64 / 1_000_000.0
        );
    }
}

fn run_array() -> u64 {
    let queue = Arc::new(ArrayQueue::new(PRELOAD * 4));
    for _ in 0..PRELOAD {
        queue.push(1u64).unwrap();
    }
    run(
        |queue| queue.pop().map(|v| queue.push(v).is_ok()).unwrap_or(false),
        queue,
    )
}

fn run_seg() -> u64 {
    let queue = Arc::new(SegQueue::new());
    for _ in 0..PRELOAD {
        queue.push(1u64);
    }
    run(|queue| queue.pop().map(|v| queue.push(v)).is_some(), queue)
}

fn run<Q, F>(mut step: F, queue: Arc<Q>) -> u64
where
    Q: Send + Sync + 'static,
    F: FnMut(&Q) -> bool + Send + Copy,
{
    let barrier = Arc::new(Barrier::new(THREADS));
    let total = Arc::new(AtomicU64::new(0));

    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            let queue = Arc::clone(&queue);
            let barrier = Arc::clone(&barrier);
            let total = Arc::clone(&total);
            scope.spawn(move || {
                barrier.wait();
                let start = Instant::now();
                let mut ops = 0u64;
                while start.elapsed() < Duration::from_secs(SECONDS) {
                    if step(&queue) {
                        ops += 1;
                    }
                }
                total.fetch_add(ops, Ordering::Relaxed);
            });
        }
    });

    total.load(Ordering::Relaxed)
}
