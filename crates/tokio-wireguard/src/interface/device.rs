use crossbeam_queue::SegQueue;
use std::collections::VecDeque;
use std::sync::Arc;

use smoltcp::phy::{DeviceCapabilities, Medium, RxToken, TxToken};

#[derive(Debug)]
pub struct Device {
    recv: FastToken,
    send: FastToken,
    mtu: usize,
    // High-performance packet pools
    packet_pool: Arc<SegQueue<Vec<u8>>>,
}

#[derive(Debug)]
pub struct FastToken {
    queue: FastPacketQueue,
    buffer: Vec<u8>,
}

impl Device {
    pub fn new(config: &crate::config::Interface) -> Self {
        let packet_pool = Arc::new(SegQueue::new());
        let max_pool_size = 1024; // Increased pool size for better performance

        // Pre-populate the pool with buffers - using more optimal sizes
        let buffer_size = config.mtu.unwrap_or(1420) + 128;
        for _ in 0..max_pool_size / 2 {
            let mut buffer = Vec::with_capacity(buffer_size);
            // Pre-allocate to avoid runtime allocations
            buffer.resize(buffer_size, 0);
            buffer.clear(); // Reset length but keep capacity
            packet_pool.push(buffer);
        }

        Self {
            recv: FastToken::new(packet_pool.clone()),
            send: FastToken::new(packet_pool.clone()),
            mtu: config.mtu.unwrap_or(1420),
            packet_pool,
        }
    }

    pub fn enqueue_received(&mut self, packet: &[u8]) {
        self.recv.queue.enqueue_fast(packet)
    }

    pub fn dequeue_sent(&mut self) -> Option<&[u8]> {
        if !self.send.queue.is_empty() {
            self.send.queue.dequeue_fast(&mut self.send.buffer);
            Some(&self.send.buffer)
        } else {
            None
        }
    }

    pub fn can_send(&self) -> bool {
        !self.send.queue.is_empty()
    }

    // Batch processing for better performance
    #[allow(dead_code)]
    pub fn enqueue_received_batch(&mut self, packets: &[&[u8]]) {
        for packet in packets {
            self.enqueue_received(packet);
        }
    }
}

impl FastToken {
    fn new(_packet_pool: Arc<SegQueue<Vec<u8>>>) -> Self {
        Self {
            queue: FastPacketQueue::new(),
            buffer: Vec::with_capacity(2048), // Pre-allocate reasonable size
        }
    }
}

impl smoltcp::phy::Device for Device {
    type RxToken<'a> = &'a mut FastToken;
    type TxToken<'a> = &'a mut FastToken;

    fn receive(
        &mut self,
        _: smoltcp::time::Instant,
    ) -> Option<(Self::RxToken<'_>, Self::TxToken<'_>)> {
        let Self { recv, send, .. } = self;
        if !recv.queue.is_empty() {
            Some((recv, send))
        } else {
            None
        }
    }

    fn transmit(&mut self, _: smoltcp::time::Instant) -> Option<Self::TxToken<'_>> {
        let Self { send, .. } = self;
        Some(send)
    }

    fn capabilities(&self) -> DeviceCapabilities {
        let mut capacities = DeviceCapabilities::default();
        capacities.medium = Medium::Ip;
        capacities.max_transmission_unit = self.mtu;
        capacities.max_burst_size = Some(64); // Enable burst mode for better performance
        capacities.checksum = smoltcp::phy::ChecksumCapabilities::default();
        capacities
    }
}

impl RxToken for &mut FastToken {
    fn consume<R, F>(self, f: F) -> R
    where
        F: FnOnce(&[u8]) -> R,
    {
        self.queue.dequeue_fast(&mut self.buffer);
        f(&self.buffer)
    }
}

impl TxToken for &mut FastToken {
    fn consume<R, F>(self, len: usize, f: F) -> R
    where
        F: FnOnce(&mut [u8]) -> R,
    {
        // Ensure buffer has enough capacity with minimal reallocations
        if self.buffer.capacity() < len {
            self.buffer.reserve(len - self.buffer.capacity());
        }
        self.buffer.resize(len, 0);
        let result = f(&mut self.buffer);
        self.queue.enqueue_fast(&self.buffer);
        result
    }
}

#[derive(Debug)]
struct FastPacketQueue {
    lengths: VecDeque<usize>,
    buffers: VecDeque<u8>,
}

impl FastPacketQueue {
    fn new() -> Self {
        let capacity_hint = 1024; // Start with reasonable capacity
        Self {
            lengths: VecDeque::with_capacity(capacity_hint / 64), // Estimate packets
            buffers: VecDeque::with_capacity(capacity_hint),
        }
    }

    fn enqueue_fast(&mut self, packet: &[u8]) {
        // Grow capacity if needed to avoid frequent reallocations
        if self.buffers.len() + packet.len() > self.buffers.capacity() {
            let new_capacity =
                (self.buffers.capacity() * 2).max(self.buffers.len() + packet.len() + 1024);
            let mut new_buffers = VecDeque::with_capacity(new_capacity);
            new_buffers.extend(self.buffers.drain(..));
            self.buffers = new_buffers;
        }

        self.lengths.push_back(packet.len());
        self.buffers.extend(packet);
    }

    fn dequeue_fast(&mut self, buf: &mut Vec<u8>) {
        if let Some(len) = self.lengths.pop_front() {
            buf.clear();

            // Ensure buffer capacity
            if buf.capacity() < len {
                buf.reserve(len - buf.capacity());
            }

            // Efficiently copy data
            buf.extend(self.buffers.drain(..len));
        }
    }

    fn is_empty(&self) -> bool {
        self.lengths.is_empty()
    }
}
