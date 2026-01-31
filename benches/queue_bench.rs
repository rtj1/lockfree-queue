//! Benchmarks for lock-free queues
//!
//! Run with: cargo bench

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput, BenchmarkId};
use lockfree_queue::{SpscQueue, MpmcQueue};
use std::sync::Arc;
use std::thread;

/// Benchmark single-threaded SPSC push/pop
fn bench_spsc_single_thread(c: &mut Criterion) {
    let mut group = c.benchmark_group("spsc_single_thread");
    group.throughput(Throughput::Elements(1));

    for size in [64, 256, 1024, 4096].iter() {
        group.bench_with_input(BenchmarkId::new("push_pop", size), size, |b, &size| {
            let (tx, rx) = SpscQueue::<u64>::new(size).split();
            b.iter(|| {
                tx.push(black_box(42)).unwrap();
                black_box(rx.pop())
            });
        });
    }

    group.finish();
}

/// Benchmark SPSC throughput with producer-consumer threads
fn bench_spsc_threaded(c: &mut Criterion) {
    let mut group = c.benchmark_group("spsc_threaded");

    for &count in &[10_000, 100_000, 1_000_000] {
        group.throughput(Throughput::Elements(count as u64));
        group.bench_with_input(BenchmarkId::new("throughput", count), &count, |b, &count| {
            b.iter(|| {
                let (tx, rx) = SpscQueue::<u64>::new(1024).split();

                let producer = thread::spawn(move || {
                    for i in 0..count {
                        while tx.push(i as u64).is_err() {
                            std::hint::spin_loop();
                        }
                    }
                });

                let consumer = thread::spawn(move || {
                    let mut received = 0;
                    while received < count {
                        if rx.pop().is_some() {
                            received += 1;
                        } else {
                            std::hint::spin_loop();
                        }
                    }
                });

                producer.join().unwrap();
                consumer.join().unwrap();
            });
        });
    }

    group.finish();
}

/// Benchmark MPMC with varying producer/consumer counts
fn bench_mpmc_scaling(c: &mut Criterion) {
    let mut group = c.benchmark_group("mpmc_scaling");

    let total_items = 100_000usize;
    group.throughput(Throughput::Elements(total_items as u64));

    for &(producers, consumers) in &[(1, 1), (2, 2), (4, 4), (4, 1), (1, 4)] {
        let name = format!("{}p_{}c", producers, consumers);
        group.bench_function(&name, |b| {
            b.iter(|| {
                let queue = Arc::new(MpmcQueue::<u64>::new(1024));
                let items_per_producer = total_items / producers;

                // Spawn producers
                let mut producer_handles = vec![];
                for p in 0..producers {
                    let q = Arc::clone(&queue);
                    producer_handles.push(thread::spawn(move || {
                        for i in 0..items_per_producer {
                            let val = (p * items_per_producer + i) as u64;
                            while q.push(val).is_err() {
                                std::hint::spin_loop();
                            }
                        }
                    }));
                }

                // Spawn consumers
                let consumed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let mut consumer_handles = vec![];
                for _ in 0..consumers {
                    let q = Arc::clone(&queue);
                    let c = Arc::clone(&consumed);
                    consumer_handles.push(thread::spawn(move || {
                        loop {
                            match q.pop() {
                                Some(_) => {
                                    if c.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
                                        >= total_items
                                    {
                                        break;
                                    }
                                }
                                None => {
                                    if c.load(std::sync::atomic::Ordering::Relaxed) >= total_items {
                                        break;
                                    }
                                    std::hint::spin_loop();
                                }
                            }
                        }
                    }));
                }

                for h in producer_handles {
                    h.join().unwrap();
                }
                for h in consumer_handles {
                    h.join().unwrap();
                }
            });
        });
    }

    group.finish();
}

/// Benchmark against std::sync::mpsc for comparison
fn bench_comparison_std_mpsc(c: &mut Criterion) {
    let mut group = c.benchmark_group("comparison");

    let count = 100_000usize;
    group.throughput(Throughput::Elements(count as u64));

    // std::sync::mpsc
    group.bench_function("std_mpsc", |b| {
        b.iter(|| {
            let (tx, rx) = std::sync::mpsc::sync_channel::<u64>(1024);

            let producer = thread::spawn(move || {
                for i in 0..count {
                    tx.send(i as u64).unwrap();
                }
            });

            let consumer = thread::spawn(move || {
                for _ in 0..count {
                    black_box(rx.recv().unwrap());
                }
            });

            producer.join().unwrap();
            consumer.join().unwrap();
        });
    });

    // Our SPSC
    group.bench_function("lockfree_spsc", |b| {
        b.iter(|| {
            let (tx, rx) = SpscQueue::<u64>::new(1024).split();

            let producer = thread::spawn(move || {
                for i in 0..count {
                    while tx.push(i as u64).is_err() {
                        std::hint::spin_loop();
                    }
                }
            });

            let consumer = thread::spawn(move || {
                let mut received = 0;
                while received < count {
                    if rx.pop().is_some() {
                        received += 1;
                    } else {
                        std::hint::spin_loop();
                    }
                }
            });

            producer.join().unwrap();
            consumer.join().unwrap();
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_spsc_single_thread,
    bench_spsc_threaded,
    bench_mpmc_scaling,
    bench_comparison_std_mpsc,
);
criterion_main!(benches);
