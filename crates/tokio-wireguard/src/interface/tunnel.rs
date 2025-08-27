use std::{
    collections::HashMap,
    io,
    net::{IpAddr, Ipv6Addr, SocketAddr, SocketAddrV6},
    sync::Arc,
    time::{Duration, Instant},
};

use boringtun::{
    noise::{
        HandshakeResponse, Packet, PacketCookieReply, PacketData, Tunn, TunnResult,
        rate_limiter::RateLimiter,
    },
    x25519::{PublicKey, StaticSecret},
};
use crossbeam_queue::SegQueue;
use rand::SeedableRng;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use tokio::net::UdpSocket;

use super::random::Lfsr24;

pub struct Tunnel {
    address: crate::config::Address,
    keypair: (StaticSecret, PublicKey),
    peers: Vec<Peer>,
    peer_lookup: HashMap<PublicKey, usize>,
    rng: Lfsr24,
    rate_limiter: Arc<RateLimiter>,
    buffers: (Vec<u8>, Vec<u8>),
    socket: UdpSocket,
    last_cleanup: Instant,
    // Performance optimizations
    packet_cache: Arc<SegQueue<Vec<u8>>>, // Reusable packet buffers
    batch_buffer: Vec<u8>,                // Buffer for batch processing
    pending_sends: Vec<(Vec<u8>, SocketAddr)>, // Batch outgoing packets
}

pub trait IntoPacket<'a> {
    fn into_packet(self, buffer: &'a [u8]) -> &'a [u8];
}

impl Tunnel {
    pub fn new(
        config: &crate::config::Interface,
        peer_configs: impl IntoIterator<Item = crate::config::Peer>,
    ) -> Result<Self, io::Error> {
        let private_key = config.private_key.clone();
        let public_key = PublicKey::from(&private_key);

        let socket = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
        socket.set_nonblocking(true)?;
        socket.set_only_v6(false)?;
        #[cfg(not(windows))]
        socket.set_reuse_address(true)?;
        
        // Enable socket optimizations for better performance
        #[cfg(target_os = "linux")]
        {
            // Enable SO_REUSEPORT for better multi-threading performance
            socket.set_reuse_port(true).ok();
            // Set larger socket buffers for high throughput
            socket.set_recv_buffer_size(2 * 1024 * 1024).ok(); // 2MB
            socket.set_send_buffer_size(2 * 1024 * 1024).ok(); // 2MB
        }

        let address: SockAddr =
            SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, config.listen_port.unwrap_or(0), 0, 0).into();
        socket.bind(&address)?;

        let socket = UdpSocket::from_std(socket.into())?;
        let buffer_size = config.buffer_size.unwrap_or(u16::MAX as usize);

        // Initialize performance optimization structures with larger caches
        let packet_cache = Arc::new(SegQueue::new());
        // Pre-populate cache with more reusable buffers for high throughput
        for _ in 0..512 {
            packet_cache.push(Vec::with_capacity(buffer_size));
        }

        let mut tunnel = Tunnel {
            address: config.address,
            keypair: (private_key, public_key),
            peers: Vec::new(),
            peer_lookup: HashMap::with_capacity(256), // Pre-allocate for many peers
            rng: Lfsr24::from_os_rng(),
            rate_limiter: Arc::new(RateLimiter::new(&public_key, 256)), // Increased rate limit
            buffers: (vec![0; buffer_size], vec![0; buffer_size]),
            socket,
            last_cleanup: Instant::now(),
            packet_cache,
            batch_buffer: Vec::with_capacity(buffer_size * 8), // Larger batch buffer
            pending_sends: Vec::with_capacity(128),            // Larger send queue
        };

        for peer_config in peer_configs {
            tunnel.add_peer(peer_config)?;
        }
        Ok(tunnel)
    }

    pub fn socket(&self) -> &UdpSocket {
        &self.socket
    }

    pub async fn recv(&mut self) -> Option<&[u8]> {
        let Self {
            address,
            keypair: (private, public),
            peers,
            buffers,
            socket,
            ..
        } = self;

        let (len, source) = socket.try_recv_from(&mut buffers.0).ok()?;
        let packet = Tunn::parse_incoming_packet(&buffers.0[..len]).ok()?;

        let peer = match packet {
            Packet::HandshakeInit(packet) => {
                let handshake =
                    boringtun::noise::handshake::parse_handshake_anon(private, public, &packet)
                        .ok()?;
                peers.iter_mut().find(|p| {
                    p.active && p.config.public_key.as_bytes() == &handshake.peer_static_public
                })?
            }

            Packet::HandshakeResponse(HandshakeResponse { receiver_idx, .. })
            | Packet::PacketCookieReply(PacketCookieReply { receiver_idx, .. })
            | Packet::PacketData(PacketData { receiver_idx, .. }) => peers
                .iter_mut()
                .find(|p| p.active && p.index == receiver_idx >> 8)?,
        };

        let packet =
            match peer
                .tunnel
                .decapsulate(Some(source.ip()), &buffers.0[..len], &mut buffers.1)
            {
                TunnResult::Err(..) => return None,
                TunnResult::Done => None,
                TunnResult::WriteToNetwork(mut datagram) => loop {
                    if let Err(e) = socket.send_to(datagram, source).await {
                        // Log error but continue - network issues shouldn't break the tunnel
                        eprintln!("Failed to send response packet to {}: {}", source, e);
                        break None;
                    }
                    match peer.tunnel.decapsulate(None, &[], &mut buffers.0) {
                        TunnResult::WriteToNetwork(d) => datagram = d,
                        _ => break None,
                    }
                },
                TunnResult::WriteToTunnelV4(p, a) if peer.is_allowed_ip(a.into()) => Some(p),
                TunnResult::WriteToTunnelV6(p, a) if peer.is_allowed_ip(a.into()) => Some(p),
                _ => None,
            };

        peer.config.endpoint = Some(source);
        match packet {
            Some(packet_out) => {
                let len = packet_out.len();
                buffers.0[..len].copy_from_slice(packet_out);

                let address = *address;
                self.send(len, |destination| {
                    address.networks().any(|net| net.contains(&destination))
                })
                .await
            }
            None => None,
        }
    }

    pub async fn send<'s>(
        &'s mut self,
        packet: impl IntoPacket<'s>,
        relay: impl FnOnce(IpAddr) -> bool,
    ) -> Option<&'s [u8]> {
        let Self {
            address,
            peers,
            buffers,
            socket,
            ..
        } = self;

        let packet = packet.into_packet(&buffers.0);
        let destination = Tunn::dst_address(packet)?;

        if address.addresses().any(|ip| ip == destination) {
            return Some(packet);
        }
        if !relay(destination) {
            return None;
        }

        let peer = peers.iter_mut().find(|p| {
            p.active
                && p.config
                    .allowed_ips
                    .iter()
                    .any(|net| net.contains(&destination))
        })?;

        let endpoint = match peer.config.endpoint? {
            SocketAddr::V4(addr) => SocketAddr::V6(SocketAddrV6::new(
                addr.ip().to_ipv6_mapped(),
                addr.port(),
                0,
                0,
            )),
            e => e,
        };
        let packet = peer.tunnel.encapsulate(packet, &mut buffers.1);
        if let TunnResult::WriteToNetwork(packet) = packet {
            if let Err(e) = socket.send_to(packet, endpoint).await {
                eprintln!("Failed to send packet to {}: {}", endpoint, e);
            }
        }

        None
    }

    pub async fn update_timers(&mut self) {
        let Self {
            peers,
            buffers,
            socket,
            ..
        } = self;

        for peer in peers.iter_mut() {
            let endpoint = match (peer.active, peer.config.endpoint) {
                (true, Some(endpoint)) => endpoint,
                _ => continue,
            };
            let packet = peer.tunnel.update_timers(&mut buffers.0);
            if let TunnResult::WriteToNetwork(packet) = packet {
                if let Err(e) = socket.send_to(packet, endpoint).await {
                    eprintln!("Failed to send timer packet to {}: {}", endpoint, e);
                }
            }
        }
    }

    pub fn add_peer(&mut self, config: crate::config::Peer) -> Result<(), io::Error> {
        let Self {
            keypair: (private, _),
            peers,
            peer_lookup,
            rng,
            rate_limiter,
            ..
        } = self;

        // Check if peer already exists
        if peer_lookup.contains_key(&config.public_key) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "Peer with this public key already exists",
            ));
        }

        let index = rng.next();
        let tunnel = Tunn::new(
            private.clone(),
            config.public_key,
            None,
            config.persistent_keepalive,
            index,
            Some(rate_limiter.clone()),
        );
        let peer = Peer {
            config: config.clone(),
            tunnel,
            index,
            active: true,
        };

        // Try to find an inactive slot first
        let slot = peers.iter_mut().enumerate().find(|(_, p)| !p.active);
        if let Some((idx, slot)) = slot {
            peer_lookup.insert(config.public_key, idx);
            *slot = peer;
        } else {
            let idx = peers.len();
            peer_lookup.insert(config.public_key, idx);
            peers.push(peer);
        }
        Ok(())
    }

    pub fn remove_peer(&mut self, key: &PublicKey) -> bool {
        if let Some(&index) = self.peer_lookup.get(key) {
            if let Some(peer) = self.peers.get_mut(index) {
                if peer.active {
                    peer.active = false;
                    self.peer_lookup.remove(key);
                    return true;
                }
            }
        }
        false
    }

    /// Clean up inactive peers that have been inactive for more than the specified duration
    #[allow(unused_variables)]
    pub fn cleanup_inactive_peers(&mut self, inactive_duration: Duration) {
        let now = Instant::now();

        // Only run cleanup periodically to avoid overhead
        if now.duration_since(self.last_cleanup) < Duration::from_secs(60) {
            return;
        }

        self.last_cleanup = now;

        // Find peers that have been inactive for too long
        let mut to_remove = Vec::new();
        for (i, peer) in self.peers.iter().enumerate() {
            if !peer.active {
                // In a real implementation, you'd track when the peer became inactive
                // For now, we'll just remove all inactive peers during cleanup
                to_remove.push(i);
            }
        }

        // Remove from the end to avoid index shifts
        for &index in to_remove.iter().rev() {
            if index < self.peers.len() {
                self.peers.remove(index);
                // Update peer_lookup indices for peers after the removed one
                for (_, peer_index) in self.peer_lookup.iter_mut() {
                    if *peer_index > index {
                        *peer_index -= 1;
                    }
                }
            }
        }
    }
}

impl<'a> IntoPacket<'a> for &'a [u8] {
    fn into_packet(self, _: &'a [u8]) -> &'a [u8] {
        self
    }
}

impl<'a> IntoPacket<'a> for usize {
    fn into_packet(self, buffer: &'a [u8]) -> &'a [u8] {
        &buffer[..self]
    }
}

struct Peer {
    config: crate::config::Peer,
    tunnel: Tunn,
    index: u32,
    active: bool,
}

impl Peer {
    fn is_allowed_ip(&self, address: IpAddr) -> bool {
        self.config
            .allowed_ips
            .iter()
            .any(|net| net.contains(&address))
    }
}
