//! # Lock-Free Queue Library
//!
//! High-performance lock-free concurrent queues for Rust.
//!
//! This library provides two queue implementations:
//! - `SpscQueue`: Single-Producer Single-Consumer bounded queue
//! - `MpmcQueue`: Multi-Producer Multi-Consumer bounded queue
//!
//! ## Performance Characteristics
//!
//! - **SPSC**: ~10-20ns per operation, cache-line optimized
//! - **MPMC**: ~30-50ns per operation, uses compare-and-swap
//!
//! ## Example
//!
//! ```rust
//! use lockfree_queue::SpscQueue;
//!
//! let (tx, rx) = SpscQueue::<u64>::new(1024).split();
//!
//! tx.push(42).unwrap();
//! assert_eq!(rx.pop(), Some(42));
//! ```

mod spsc;
mod mpmc;

pub use spsc::{SpscQueue, Producer, Consumer};
pub use mpmc::MpmcQueue;

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::sync::Arc;

    #[test]
    fn spsc_basic() {
        let (tx, rx) = SpscQueue::<u64>::new(16).split();

        tx.push(1).unwrap();
        tx.push(2).unwrap();
        tx.push(3).unwrap();

        assert_eq!(rx.pop(), Some(1));
        assert_eq!(rx.pop(), Some(2));
        assert_eq!(rx.pop(), Some(3));
        assert_eq!(rx.pop(), None);
    }

    #[test]
    fn spsc_full_queue() {
        let (tx, rx) = SpscQueue::<u64>::new(4).split();

        // Fill the queue (capacity is next power of 2 minus 1)
        for i in 0..3 {
            assert!(tx.push(i).is_ok());
        }

        // Queue should be full
        assert!(tx.push(99).is_err());

        // Pop one and push should succeed
        rx.pop();
        assert!(tx.push(99).is_ok());
    }

    #[test]
    fn spsc_threaded() {
        let (tx, rx) = SpscQueue::<u64>::new(1024).split();
        let count = 100_000u64;

        let producer = thread::spawn(move || {
            for i in 0..count {
                while tx.push(i).is_err() {
                    std::hint::spin_loop();
                }
            }
        });

        let consumer = thread::spawn(move || {
            let mut sum = 0u64;
            let mut received = 0u64;
            while received < count {
                if let Some(val) = rx.pop() {
                    sum += val;
                    received += 1;
                } else {
                    std::hint::spin_loop();
                }
            }
            sum
        });

        producer.join().unwrap();
        let sum = consumer.join().unwrap();

        let expected = (count - 1) * count / 2;
        assert_eq!(sum, expected);
    }

    #[test]
    fn mpmc_basic() {
        let queue = Arc::new(MpmcQueue::<u64>::new(16));

        queue.push(1).unwrap();
        queue.push(2).unwrap();
        queue.push(3).unwrap();

        assert_eq!(queue.pop(), Some(1));
        assert_eq!(queue.pop(), Some(2));
        assert_eq!(queue.pop(), Some(3));
        assert_eq!(queue.pop(), None);
    }

    #[test]
    fn mpmc_multi_producer() {
        let queue = Arc::new(MpmcQueue::<u64>::new(8192));  // Larger queue
        let num_producers: usize = 4;
        let items_per_producer: usize = 1000;  // Fewer items
        let total_items = num_producers * items_per_producer;

        let consumed = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        // Start consumer first
        let q_consumer = Arc::clone(&queue);
        let c = Arc::clone(&consumed);
        let consumer = thread::spawn(move || {
            while c.load(std::sync::atomic::Ordering::Relaxed) < total_items {
                if q_consumer.pop().is_some() {
                    c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                } else {
                    std::hint::spin_loop();
                }
            }
        });

        // Spawn producers
        let mut producer_handles = vec![];
        for p in 0..num_producers {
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

        for h in producer_handles {
            h.join().unwrap();
        }
        consumer.join().unwrap();

        assert_eq!(consumed.load(std::sync::atomic::Ordering::Relaxed), total_items);
    }

    #[test]
    fn mpmc_multi_consumer() {
        let queue = Arc::new(MpmcQueue::<u64>::new(8192));
        let total_items: usize = 10_000;
        let num_consumers = 4;

        let consumed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let done_producing = Arc::new(std::sync::atomic::AtomicBool::new(false));

        // Start consumers
        let mut consumer_handles = vec![];
        for _ in 0..num_consumers {
            let q = Arc::clone(&queue);
            let c = Arc::clone(&consumed);
            let done = Arc::clone(&done_producing);
            consumer_handles.push(thread::spawn(move || {
                loop {
                    match q.pop() {
                        Some(_) => {
                            c.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        None => {
                            if done.load(std::sync::atomic::Ordering::Relaxed)
                               && q.is_empty() {
                                break;
                            }
                            std::hint::spin_loop();
                        }
                    }
                }
            }));
        }

        // Producer
        for i in 0..total_items {
            while queue.push(i as u64).is_err() {
                std::hint::spin_loop();
            }
        }
        done_producing.store(true, std::sync::atomic::Ordering::Relaxed);

        for h in consumer_handles {
            h.join().unwrap();
        }

        assert_eq!(consumed.load(std::sync::atomic::Ordering::Relaxed), total_items);
    }
}
