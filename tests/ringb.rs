use admission::{RingB, RingBReadPos, RingBStream, RingBWritePos, SoftRingBStream};
use std::collections::HashSet;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn push_then_pop_i32() {
    let stream = RingBStream::<i32, 16>::new();
    let mut writer = stream.writer();
    let mut reader = stream.reader();

    writer.push(42);

    assert_eq!(reader.pop(), 42);
}

#[test]
fn non_copy_values_round_trip() {
    let stream = RingBStream::<String, 16>::new();
    let mut writer = stream.writer();
    let mut reader = stream.reader();

    writer.push(String::from("hello"));

    assert_eq!(reader.pop(), "hello");
}

#[test]
fn try_pop_returns_none_when_empty() {
    let stream = RingBStream::<i32, 16>::new();
    let mut writer = stream.writer();
    let mut reader = stream.reader();

    assert_eq!(reader.try_pop(), None);
    assert!(writer.try_push(7));
    assert_eq!(reader.try_pop(), Some(7));
    assert_eq!(reader.try_pop(), None);
}

#[test]
fn try_push_stops_when_full() {
    let stream = RingBStream::<i32, 16>::new();
    let mut writer = stream.writer();
    let mut reader = stream.reader();

    for item in 0..16 {
        assert!(writer.try_push(item));
    }
    assert!(!writer.try_push(16));

    for item in 0..16 {
        assert_eq!(reader.try_pop(), Some(item));
    }
    assert!(writer.try_push(16));
    assert_eq!(reader.try_pop(), Some(16));
}

const CAPACITY: usize = 256;
const ITEMS_PER_PRODUCER: usize = 240;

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

    let producer_streams: Vec<RingBStream<i32, CAPACITY>> =
        (0..producers).map(|_| base.clone()).collect();
    let consumer_streams: Vec<RingBStream<i32, CAPACITY>> =
        (0..consumers).map(|_| base.clone()).collect();

    let producer_threads: Vec<_> = producer_streams
        .into_iter()
        .enumerate()
        .map(|(pid, stream)| {
            thread::spawn(move || {
                let mut writer = stream.writer();
                let mut timings = Vec::with_capacity(ITEMS_PER_PRODUCER);

                for offset in 0..ITEMS_PER_PRODUCER {
                    let item = (pid * ITEMS_PER_PRODUCER + offset) as i32;

                    let start = Instant::now();
                    writer.push(item);
                    timings.push(start.elapsed());
                }

                timings
            })
        })
        .collect();

    let consumer_threads: Vec<_> = consumer_streams
        .into_iter()
        .map(|stream| {
            thread::spawn(move || {
                let mut reader = stream.reader();
                let mut items = Vec::with_capacity(share);
                let mut timings = Vec::with_capacity(share);

                for _ in 0..share {
                    let start = Instant::now();
                    items.push(reader.pop());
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

#[test]
fn polling_protocol_round_trip() {
    let mut ring = RingB::<4>::new();
    let ring_ptr = &mut ring as *mut RingB<4>;
    let mut slots: [Option<i32>; 4] = [None; 4];

    let mut writer = unsafe { RingBWritePos::<4>::new(ring_ptr) };
    let mut reader = RingBReadPos::<4>::new(ring_ptr);

    unsafe {
        let w = writer.poll_begin_write() as usize;
        assert!(writer.poll_write_ready());
        slots[w] = Some(7);
        assert!(writer.poll_commit_write());

        let r = reader.poll_begin_read() as usize;
        assert!(reader.poll_read_ready());
        assert_eq!(slots[r], Some(7));
        assert!(reader.poll_commit_read());

        let _ = reader.poll_begin_read();
        assert!(!reader.poll_read_ready());
    }
}

#[test]
fn polling_write_ready_waits_for_free_slot() {
    let mut ring = RingB::<2>::new();
    let ring_ptr = &mut ring as *mut RingB<2>;
    let mut slots = [0_i32; 2];

    let mut writer = unsafe { RingBWritePos::<2>::new(ring_ptr) };
    let mut reader = RingBReadPos::<2>::new(ring_ptr);

    unsafe {
        for value in 0..2 {
            let pos = writer.poll_begin_write() as usize;
            assert!(writer.poll_write_ready());
            slots[pos] = value;
            assert!(writer.poll_commit_write());
        }

        // Full ring: the next reservation must wait for a reader.
        let pos = writer.poll_begin_write() as usize;
        assert!(!writer.poll_write_ready());

        let read_pos = reader.poll_begin_read() as usize;
        assert!(reader.poll_read_ready());
        assert_eq!(slots[read_pos], 0);
        assert!(reader.poll_commit_read());

        assert!(writer.poll_write_ready());
        slots[pos] = 2;
        assert!(writer.poll_commit_write());
    }
}

#[test]
fn polling_commit_waits_for_earlier_writers() {
    let mut ring = RingB::<4>::new();
    let ring_ptr = &mut ring as *mut RingB<4>;

    let mut writer_a = unsafe { RingBWritePos::<4>::new(ring_ptr) };
    let mut writer_b = unsafe { RingBWritePos::<4>::new(ring_ptr) };

    unsafe {
        let _ = writer_a.poll_begin_write();
        let _ = writer_b.poll_begin_write();
        assert!(writer_a.poll_write_ready());
        assert!(writer_b.poll_write_ready());

        assert!(!writer_b.poll_commit_write());
        assert!(writer_a.poll_commit_write());
        assert!(writer_b.poll_commit_write());
    }
}

#[test]
fn soft_stream_try_operations_do_not_block() {
    let stream = SoftRingBStream::<i32, 2>::new();

    assert_eq!(stream.try_pop(), None);
    assert!(stream.try_push(1));
    assert!(stream.try_push(2));
    assert!(!stream.try_push(3));
    assert_eq!(stream.try_pop(), Some(1));
    assert_eq!(stream.try_pop(), Some(2));
    assert_eq!(stream.try_pop(), None);
}

#[test]
fn soft_stream_pop_waits_for_push() {
    use std::sync::mpsc;

    let stream = Arc::new(SoftRingBStream::<i32, 16>::new());
    let (tx, rx) = mpsc::channel();

    let worker_stream = Arc::clone(&stream);
    let worker = thread::spawn(move || {
        tx.send(worker_stream.pop()).unwrap();
    });

    thread::sleep(Duration::from_millis(10));
    assert!(rx.try_recv().is_err(), "pop returned before a push");

    stream.push(99);
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        99,
        "pop was not woken by the push"
    );
    worker.join().unwrap();
}

#[test]
fn soft_stream_push_waits_for_pop() {
    let stream = Arc::new(SoftRingBStream::<i32, 2>::new());
    stream.push(0);
    stream.push(1);

    let worker_stream = Arc::clone(&stream);
    let worker = thread::spawn(move || worker_stream.push(2));

    thread::sleep(Duration::from_millis(10));
    assert!(!worker.is_finished(), "push did not wait on a full ring");

    assert_eq!(stream.pop(), 0);
    worker.join().unwrap();

    assert_eq!(stream.pop(), 1);
    assert_eq!(stream.pop(), 2);
}
