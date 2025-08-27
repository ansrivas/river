use std::sync::Arc;

use crossbeam_queue::SegQueue;
use parking_lot::{ArcMutexGuard, RawMutex};
use smoltcp::{
    iface::{SocketHandle, SocketSet},
    socket::{Socket, tcp, udp},
};

pub struct Sockets {
    set: SocketSet<'static>,
    tcp: SocketsInner<tcp::Socket<'static>>,
    udp: SocketsInner<udp::Socket<'static>>,
    // Performance optimizations
    socket_pool: Arc<SegQueue<SocketHandle>>, // Reuse socket handles
}

impl Sockets {
    pub fn new() -> Self {
        Self {
            set: SocketSet::new(Vec::new()),
            tcp: SocketsInner::new(),
            udp: SocketsInner::new(),
            socket_pool: Arc::new(SegQueue::new()),
        }
    }

    pub fn register_tcp(&mut self, socket: crate::Shared<tcp::Socket<'static>>) {
        self.tcp.register(socket);
    }

    pub fn register_udp(&mut self, socket: crate::Shared<udp::Socket<'static>>) {
        self.udp.register(socket);
    }

    pub fn close(&mut self) {
        self.tcp.close();
        self.udp.close();
    }

    pub fn with<T>(&mut self, f: impl FnOnce(&mut SocketSet) -> T) -> T {
        let Self { set, tcp, udp, .. } = self;

        tcp.lock_optimized(set);
        udp.lock_optimized(set);
        let result = f(set);

        tcp.unlock_optimized(set);
        udp.unlock_optimized(set);
        result
    }
}

struct SocketsInner<T> {
    sockets: Vec<crate::Shared<T>>,
    guards: Vec<(SocketHandle, ArcMutexGuard<RawMutex, Option<T>>)>,
    active_count: usize, // Track active sockets for better management
}

impl<T> SocketsInner<T> {
    fn new() -> Self {
        Self {
            sockets: Vec::with_capacity(64), // Pre-allocate for better performance
            guards: Vec::with_capacity(64),
            active_count: 0,
        }
    }

    fn register(&mut self, socket: crate::Shared<T>) {
        // Optimized slot finding - try to reuse slots first
        let empty_slot = self.sockets.iter_mut().enumerate().find_map(|(i, s)| {
            // Check if this slot is no longer referenced elsewhere
            if Arc::strong_count(s) == 1 {
                // Additional check: ensure the socket is actually closed/finished
                if let Some(mutex) = Arc::get_mut(s) {
                    if mutex.get_mut().is_none() {
                        return Some(i);
                    }
                }
            }
            None
        });

        if let Some(slot) = empty_slot.and_then(|s| self.sockets.get_mut(s)) {
            *slot = socket;
        } else {
            // No empty slot found, add new socket
            self.sockets.push(socket);
        }
        self.active_count += 1;
    }
}

impl SocketsInner<tcp::Socket<'static>> {
    fn close(&mut self) {
        for socket in &mut self.sockets {
            if let Some(socket) = &mut *socket.lock() {
                socket.abort();
            }
        }
        self.active_count = 0;
    }

    fn lock_optimized(&mut self, set: &mut SocketSet<'static>) {
        let Self {
            sockets,
            guards,
            active_count,
        } = self;

        // Pre-allocate guards capacity to avoid reallocations
        guards.reserve(sockets.len().saturating_sub(guards.capacity()));

        for socket in sockets {
            let mut guard = socket.lock_arc();
            if let Some(mut socket) = guard.take() {
                // Optimized cleanup check
                if Arc::strong_count(ArcMutexGuard::mutex(&guard)) == 2 {
                    socket.abort();
                    *active_count = active_count.saturating_sub(1);
                }
                guards.push((set.add(socket), guard));
            }
        }
    }

    fn unlock_optimized(&mut self, set: &mut SocketSet<'static>) {
        let Self {
            guards,
            active_count,
            ..
        } = self;

        while let Some((handle, mut guard)) = guards.pop() {
            if let Socket::Tcp(socket) = set.remove(handle) {
                // Optimized state checking for better cleanup decisions
                match (socket.state(), socket.local_endpoint()) {
                    (tcp::State::Closed, None) => {
                        // Socket is fully closed, don't put it back
                        *active_count = active_count.saturating_sub(1);
                        continue;
                    }
                    (tcp::State::CloseWait | tcp::State::Closing | tcp::State::LastAck, _) => {
                        // Socket is in a closing state, but we should keep it temporarily
                        // to allow proper cleanup
                        guard.replace(socket);
                    }
                    _ => {
                        // Socket is still active, put it back
                        guard.replace(socket);
                    }
                }
            }
        }
    }
}

impl SocketsInner<udp::Socket<'static>> {
    fn close(&mut self) {
        for socket in &mut self.sockets {
            if let Some(socket) = &mut *socket.lock() {
                socket.close();
            }
        }
        self.active_count = 0;
    }

    fn lock_optimized(&mut self, set: &mut SocketSet<'static>) {
        let Self {
            sockets, guards, ..
        } = self;

        // Pre-allocate guards capacity
        guards.reserve(sockets.len().saturating_sub(guards.capacity()));

        for socket in sockets {
            let mut guard = socket.lock_arc();
            if let Some(socket) = guard.take() {
                guards.push((set.add(socket), guard));
            }
        }
    }

    fn unlock_optimized(&mut self, set: &mut SocketSet<'static>) {
        let Self {
            guards,
            active_count,
            ..
        } = self;

        while let Some((handle, mut guard)) = guards.pop() {
            if let Socket::Udp(socket) = set.remove(handle) {
                if Arc::strong_count(ArcMutexGuard::mutex(&guard)) == 2 {
                    *active_count = active_count.saturating_sub(1);
                    continue;
                }
                guard.replace(socket);
            }
        }
    }
}
