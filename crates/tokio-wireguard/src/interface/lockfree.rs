use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// High-performance lock-free ring buffer for packet processing
pub struct LockFreeRingBuffer<T> {
    buffer: Vec<T>,
    head: AtomicUsize,
    tail: AtomicUsize,
    capacity: usize,
}

impl<T: Default + Clone> LockFreeRingBuffer<T> {
    pub fn new(capacity: usize) -> Self {
        // Ensure capacity is power of 2 for efficient modulo operations
        let capacity = capacity.next_power_of_two();
        let mut buffer = Vec::with_capacity(capacity);
        buffer.resize(capacity, T::default());

        Self {
            buffer,
            head: AtomicUsize::new(0),
            tail: AtomicUsize::new(0),
            capacity,
        }
    }

    pub fn push(&self, item: T) -> Result<(), T> {
        let tail = self.tail.load(Ordering::Relaxed);
        let next_tail = (tail + 1) & (self.capacity - 1);

        // Check if buffer is full
        if next_tail == self.head.load(Ordering::Acquire) {
            return Err(item);
        }

        // Safety: We've ensured the slot is available
        unsafe {
            let ptr = self.buffer.as_ptr().add(tail) as *mut T;
            std::ptr::write(ptr, item);
        }

        self.tail.store(next_tail, Ordering::Release);
        Ok(())
    }

    pub fn pop(&self) -> Option<T> {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Acquire);

        if head == tail {
            return None; // Buffer is empty
        }

        // Safety: We've ensured the slot has data
        let item = unsafe {
            let ptr = self.buffer.as_ptr().add(head);
            std::ptr::read(ptr)
        };

        let next_head = (head + 1) & (self.capacity - 1);
        self.head.store(next_head, Ordering::Release);

        Some(item)
    }

    pub fn is_empty(&self) -> bool {
        self.head.load(Ordering::Relaxed) == self.tail.load(Ordering::Relaxed)
    }

    pub fn len(&self) -> usize {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Relaxed);
        (tail.wrapping_sub(head)) & (self.capacity - 1)
    }

    pub fn capacity(&self) -> usize {
        self.capacity - 1 // One slot is reserved to distinguish empty from full
    }
}

unsafe impl<T: Send> Send for LockFreeRingBuffer<T> {}
unsafe impl<T: Send> Sync for LockFreeRingBuffer<T> {}

/// Specialized ring buffer for packet data
pub type PacketRingBuffer = LockFreeRingBuffer<Vec<u8>>;

impl PacketRingBuffer {
    pub fn new_packet_buffer(capacity: usize, packet_size_hint: usize) -> Arc<Self> {
        let ring = Self::new(capacity);
        
        // Pre-populate with empty vectors of appropriate capacity
        for _ in 0..capacity / 2 {
            let mut vec = Vec::with_capacity(packet_size_hint);
            vec.clear();
            let _ = ring.push(vec);
        }

        Arc::new(ring)
    }
}
