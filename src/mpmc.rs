//! Multi-Producer Multi-Consumer Lock-Free Bounded Queue
//!
//! This implementation uses a ring buffer with per-slot sequence numbers
//! to coordinate multiple producers and consumers without locks.
//!
//! ## Algorithm
//!
//! Based on Dmitry Vyukov's bounded MPMC queue:
//! - Each slot has a sequence number
//! - Producers CAS the head, write data, then update slot sequence
//! - Consumers CAS the tail, read data, then update slot sequence
//!
//! ## Memory Ordering
//!
//! - Sequence numbers use Acquire/Release ordering
//! - Head/Tail use Relaxed ordering with CAS for synchronization
//!
//! ## Performance
//!
//! Achieves ~30-50ns per operation under contention by:
//! - Lock-free progress guarantees
//! - Cache-line padding for hot variables
//! - Power-of-2 capacity for fast modulo

use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicUsize, Ordering};
use crossbeam_utils::CachePadded;

/// Error returned when the queue is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MpmcFull<T>(pub T);

/// A slot in the MPMC queue ring buffer.
struct Slot<T> {
    /// Sequence number for this slot
    sequence: AtomicUsize,
    /// The actual data
    data: UnsafeCell<Option<T>>,
}

/// A bounded multi-producer multi-consumer lock-free queue.
///
/// Unlike `SpscQueue`, this can be shared directly via `Arc`:
///
/// ```rust
/// use lockfree_queue::MpmcQueue;
/// use std::sync::Arc;
/// use std::thread;
///
/// let queue = Arc::new(MpmcQueue::<u64>::new(1024));
///
/// let q1 = Arc::clone(&queue);
/// let producer = thread::spawn(move || {
///     for i in 0..100 {
///         while q1.push(i).is_err() {
///             std::hint::spin_loop();
///         }
///     }
/// });
///
/// let q2 = Arc::clone(&queue);
/// let consumer = thread::spawn(move || {
///     let mut count = 0;
///     while count < 100 {
///         if q2.pop().is_some() {
///             count += 1;
///         }
///     }
/// });
///
/// producer.join().unwrap();
/// consumer.join().unwrap();
/// ```
pub struct MpmcQueue<T> {
    /// Ring buffer of slots
    buffer: Box<[Slot<T>]>,
    /// Capacity (power of 2)
    capacity: usize,
    /// Mask for fast modulo
    mask: usize,
    /// Write position
    head: CachePadded<AtomicUsize>,
    /// Read position
    tail: CachePadded<AtomicUsize>,
}

unsafe impl<T: Send> Send for MpmcQueue<T> {}
unsafe impl<T: Send> Sync for MpmcQueue<T> {}

impl<T> MpmcQueue<T> {
    /// Creates a new MPMC queue with the given capacity.
    ///
    /// The actual capacity will be rounded up to the next power of 2.
    ///
    /// # Panics
    ///
    /// Panics if capacity is 0.
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "capacity must be > 0");

        let capacity = capacity.next_power_of_two();

        // Initialize slots with sequence numbers
        let buffer: Vec<Slot<T>> = (0..capacity)
            .map(|i| Slot {
                sequence: AtomicUsize::new(i),
                data: UnsafeCell::new(None),
            })
            .collect();

        MpmcQueue {
            buffer: buffer.into_boxed_slice(),
            capacity,
            mask: capacity - 1,
            head: CachePadded::new(AtomicUsize::new(0)),
            tail: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    /// Attempts to push an item onto the queue.
    ///
    /// Returns `Err(MpmcFull(item))` if the queue is full.
    ///
    /// This operation is lock-free and will make progress as long as
    /// at least one thread is making progress.
    #[inline]
    pub fn push(&self, item: T) -> Result<(), MpmcFull<T>> {
        let mut head = self.head.load(Ordering::Relaxed);

        loop {
            let slot = &self.buffer[head & self.mask];
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as isize - head as isize;

            if diff == 0 {
                // Slot is ready for writing
                match self.head.compare_exchange_weak(
                    head,
                    head.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // We own this slot, write the data
                        unsafe {
                            *slot.data.get() = Some(item);
                        }
                        // Publish by updating sequence
                        slot.sequence.store(head.wrapping_add(1), Ordering::Release);
                        return Ok(());
                    }
                    Err(h) => {
                        // CAS failed, retry with new head
                        head = h;
                    }
                }
            } else if diff < 0 {
                // Queue is full
                return Err(MpmcFull(item));
            } else {
                // Slot is being written by another producer, reload head
                head = self.head.load(Ordering::Relaxed);
            }
        }
    }

    /// Attempts to pop an item from the queue.
    ///
    /// Returns `None` if the queue is empty.
    ///
    /// This operation is lock-free and will make progress as long as
    /// at least one thread is making progress.
    #[inline]
    pub fn pop(&self) -> Option<T> {
        let mut tail = self.tail.load(Ordering::Relaxed);

        loop {
            let slot = &self.buffer[tail & self.mask];
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as isize - (tail.wrapping_add(1)) as isize;

            if diff == 0 {
                // Slot has data ready
                match self.tail.compare_exchange_weak(
                    tail,
                    tail.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // We own this slot, read the data
                        let item = unsafe { (*slot.data.get()).take() };
                        // Mark slot as available for next round
                        slot.sequence.store(tail.wrapping_add(self.capacity), Ordering::Release);
                        return item;
                    }
                    Err(t) => {
                        // CAS failed, retry with new tail
                        tail = t;
                    }
                }
            } else if diff < 0 {
                // Queue is empty
                return None;
            } else {
                // Slot is being read by another consumer, reload tail
                tail = self.tail.load(Ordering::Relaxed);
            }
        }
    }

    /// Returns true if the queue appears empty.
    ///
    /// Note: This is a snapshot and may be stale immediately.
    #[inline]
    pub fn is_empty(&self) -> bool {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Relaxed);
        head == tail
    }

    /// Returns the approximate number of items in the queue.
    ///
    /// Note: This is a snapshot and may be stale immediately.
    #[inline]
    pub fn len(&self) -> usize {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Relaxed);
        head.wrapping_sub(tail)
    }

    /// Returns the capacity of the queue.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

impl<T> Drop for MpmcQueue<T> {
    fn drop(&mut self) {
        // Drain remaining items
        while self.pop().is_some() {}
    }
}
