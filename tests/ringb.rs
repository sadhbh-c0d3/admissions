use admission::RingBStream;
use std::collections::HashSet;
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn push_then_pop_i32() {
    let stream = RingBStream::<i32, 16>::new();

    stream.push(42);

    assert_eq!(stream.pop(), 42);
}

const CAPACITY: usize = 256;
const ITEMS_PER_PRODUCER: usize = 256;

struct SendStream(RingBStream<i32, CAPACITY>);

// SAFETY: each handle is moved into exactly one thread and used only there.
// Handles share the ring state, but the ring protocol hands each slot to one
// reader/writer at a time.
unsafe impl Send for SendStream {}

impl SendStream {
    fn push(&self, value: i32) {
        self.0.push(value);
    }

    fn pop(&self) -> i32 {
        self.0.pop()
    }
}

fn print_stats(label: &str, timings: &mut [Duration]) {
    assert!(!timings.is_empty());
    timings.sort_unstable();

    let percentile = |p: f64| -> Duration {
        let rank = p * (timings.len() - 1) as f64;
        let lo = rank.floor() as usize;
        let hi = rank.ceil() as usize;

        if lo == hi {
            timings[lo]
        } else {
            let weight = rank - lo as f64;
            timings[lo].mul_f64(1.0 - weight) + timings[hi].mul_f64(weight)
        }
    };

    println!(
        "{label}: min={:?} p5={:?} median={:?} p95={:?} max={:?}",
        timings[0],
        percentile(0.05),
        percentile(0.50),
        percentile(0.95),
        timings[timings.len() - 1],
    );
}

fn run_case(name: &str, producers: usize, consumers: usize) {
    let total = producers * ITEMS_PER_PRODUCER;
    assert!(producers > 0 && consumers > 0);
    assert_eq!(
        total % consumers,
        0,
        "items must divide evenly among consumers"
    );
    let share = total / consumers;

    let base = RingBStream::<i32, CAPACITY>::new();

    let producer_handles: Vec<SendStream> = (0..producers)
        .map(|_| SendStream(base.handle()))
        .collect();
    let consumer_handles: Vec<SendStream> = (0..consumers)
        .map(|_| SendStream(base.handle()))
        .collect();

    let producer_threads: Vec<_> = producer_handles
        .into_iter()
        .enumerate()
        .map(|(pid, stream)| {
            thread::spawn(move || {
                let mut timings = Vec::with_capacity(ITEMS_PER_PRODUCER);

                for offset in 0..ITEMS_PER_PRODUCER {
                    let item = (pid * ITEMS_PER_PRODUCER + offset) as i32;

                    let start = Instant::now();
                    stream.push(item);
                    timings.push(start.elapsed());
                }

                timings
            })
        })
        .collect();

    let consumer_threads: Vec<_> = consumer_handles
        .into_iter()
        .map(|stream| {
            thread::spawn(move || {
                let mut items = Vec::with_capacity(share);
                let mut timings = Vec::with_capacity(share);

                for _ in 0..share {
                    let start = Instant::now();
                    items.push(stream.pop());
                    timings.push(start.elapsed());
                }

                (items, timings)
            })
        })
        .collect();

    let producer_timings: Vec<Vec<Duration>> = producer_threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    let consumer_results: Vec<(Vec<i32>, Vec<Duration>)> = consumer_threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();

    let mut items: Vec<i32> = consumer_results
        .iter()
        .flat_map(|(items, _)| items.iter().copied())
        .collect();

    assert_eq!(
        items.len(),
        total,
        "{name}: every produced item must be consumed exactly once"
    );
    assert_eq!(
        items.iter().copied().collect::<HashSet<_>>().len(),
        total,
        "{name}: every item must be distinct"
    );

    items.sort_unstable();
    assert_eq!(
        items,
        (0..total as i32).collect::<Vec<_>>(),
        "{name}: consumed set must be the full produced set"
    );

    println!("\n=== {name}: {producers} producer(s), {consumers} consumer(s), {total} items ===");

    #[cfg(feature = "print-timings")]
    {
        for (pid, timings) in producer_timings.iter().enumerate() {
            println!("producer {pid} push timings: {timings:?}");
        }
        for (cid, (_, timings)) in consumer_results.iter().enumerate() {
            println!("consumer {cid} pop timings: {timings:?}");
        }
    }

    let mut write_timings: Vec<Duration> =
        producer_timings.into_iter().flatten().collect();
    let mut read_timings: Vec<Duration> = consumer_results
        .into_iter()
        .flat_map(|(_, timings)| timings)
        .collect();

    print_stats("writer", &mut write_timings);
    print_stats("reader", &mut read_timings);
}

#[test]
fn spsc_spmc_mpsc_mpmc_full_speed() {
    run_case("SPSC", 1, 1);
    run_case("SPMC", 1, 4);
    run_case("MPSC", 4, 1);
    run_case("MPMC", 4, 4);
}
