//! Profiling harness for the admission hot path and the waiter path.
//!
//! Run with:
//!
//! ```text
//! cargo run --release --features profile --example profile
//! ```
//!
//! Without the feature the counters are all zero and the binary just prints a
//! notice.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use admission::{prof, ClusterConfig, ClusterPool, PoolConfig};

fn hot_pool() -> Arc<ClusterPool> {
    let mut config = PoolConfig::default().group(
        "analytics",
        (0..8)
            .map(|i| ClusterConfig::new(format!("trino-{i}"), 1_000_000))
            .collect(),
    );
    for i in 0..20 {
        config = config.group(
            format!("tenant-{i}"),
            vec![ClusterConfig::new(format!("t{i}"), 1_000_000)],
        );
    }
    ClusterPool::new(config)
}

fn hot_path(threads: usize, seconds: u64) {
    prof::reset();
    let pool = hot_pool();
    let stop = Arc::new(AtomicBool::new(false));

    let workers: Vec<_> = (0..threads)
        .map(|_| {
            let pool = Arc::clone(&pool);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    if let Ok(permit) = pool.try_acquire("analytics") {
                        permit.release();
                    }
                }
            })
        })
        .collect();

    std::thread::sleep(Duration::from_secs(seconds));
    stop.store(true, Ordering::Relaxed);
    for worker in workers {
        worker.join().unwrap();
    }

    prof::print(&format!("hot path, {threads} threads, {seconds}s"));
}

fn waiter_path(seconds: u64) {
    prof::reset();
    let pool = ClusterPool::new(
        PoolConfig::default().group("waiter", vec![ClusterConfig::new("only", 1)]),
    );

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();

    runtime.block_on(async move {
        let run_until = std::time::Instant::now() + Duration::from_secs(seconds);

        // 48 tasks mostly block in `acquire_timeout`; each successful holder
        // releases immediately, which notifies the next waiter. The first few
        // tasks win the free slot through the optimistic fast path, which starts
        // the notify chain.
        let mut tasks = Vec::new();
        for _ in 0..48 {
            let pool = Arc::clone(&pool);
            tasks.push(tokio::spawn(async move {
                while std::time::Instant::now() < run_until {
                    if let Ok(permit) = pool
                        .acquire_timeout("waiter", Duration::from_millis(50))
                        .await
                    {
                        permit.release();
                    }
                }
            }));
        }

        for task in tasks {
            let _ = task.await;
        }
    });

    // Drop the runtime so its worker threads exit and flush their thread-local
    // counters before printing.
    drop(runtime);

    prof::print(&format!("waiter path, {seconds}s"));
}

fn main() {
    if !prof::enabled() {
        eprintln!("note: run with `--features profile` to collect timings");
    }

    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(8);
    hot_path(threads, 3);
    waiter_path(2);
}
