use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::sync::Arc;
use std::time::{Duration, Instant};

use if_addrs::{IfAddr, get_if_addrs};
use serde::{Deserialize, Serialize};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use tokio::sync::RwLock;

pub const DISCOVERY_MCAST_ADDR: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 167);
pub const DISCOVERY_PORT: u16 = 53318;
const PEER_TTL: Duration = Duration::from_secs(10);

/// Active local IPv4 interface metadata.
#[derive(Debug, Clone, Serialize)]
pub struct LocalNicInfo {
    pub name: String,
    pub ip: Ipv4Addr,
    pub netmask: Ipv4Addr,
    pub is_link_local: bool,
}

/// Discovery beacon payload broadcast over UDP multicast on every active NIC.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerAnnouncement {
    pub version: u8,
    pub peer_id: String,
    pub hostname: String,
    pub quic_port: u16,
    pub web_port: u16,
    pub fingerprint_hex: String,
    pub ips: Vec<Ipv4Addr>,
    pub link_local_ips: Vec<Ipv4Addr>,
}

/// Live discovered peer entry.
#[derive(Debug, Clone, Serialize)]
pub struct DiscoveredPeer {
    pub peer_id: String,
    pub hostname: String,
    pub quic_port: u16,
    pub web_port: u16,
    pub fingerprint_hex: String,
    pub ips: Vec<Ipv4Addr>,
    pub link_local_ips: Vec<Ipv4Addr>,
    #[serde(skip)]
    pub last_seen: Instant,
    pub has_direct_ethernet: bool,
}

impl DiscoveredPeer {
    /// Selects the fastest reachable `(peer_ip, optional_local_bind_ip)` pair,
    /// prioritizing `169.254.x.x` Direct Ethernet over Wi-Fi/LAN.
    pub fn best_route(&self, local_nics: &[LocalNicInfo]) -> Option<(Ipv4Addr, Option<Ipv4Addr>)> {
        // 1. Prefer Direct Ethernet (169.254.x.x) if both sides have one
        if let Some(local_ll) = local_nics.iter().find(|n| n.is_link_local)
            && let Some(&peer_ll) = self.link_local_ips.first()
        {
            return Some((peer_ll, Some(local_ll.ip)));
        }

        // 2. Prefer same-subnet wired/LAN IP
        for local in local_nics.iter().filter(|n| !n.is_link_local) {
            let l_u32 = u32::from(local.ip);
            let mask_u32 = u32::from(local.netmask);
            for &peer_ip in &self.ips {
                if (u32::from(peer_ip) & mask_u32) == (l_u32 & mask_u32) {
                    return Some((peer_ip, Some(local.ip)));
                }
            }
        }

        // 3. Fallback to first advertised IP
        self.ips
            .first()
            .or_else(|| self.link_local_ips.first())
            .copied()
            .map(|ip| (ip, None))
    }

    pub fn fingerprint_bytes(&self) -> Option<[u8; 32]> {
        let raw = hex::decode(&self.fingerprint_hex).ok()?;
        if raw.len() == 32 {
            let mut out = [0u8; 32];
            out.copy_from_slice(&raw);
            Some(out)
        } else {
            None
        }
    }
}

/// Enumerates all active non-loopback IPv4 interfaces (including `169.254.x.x` APIPA).
pub fn list_active_ipv4_nics() -> Vec<LocalNicInfo> {
    let Ok(addrs) = get_if_addrs() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for iface in addrs {
        if iface.is_loopback() {
            continue;
        }
        if let IfAddr::V4(v4) = iface.addr {
            let ip = v4.ip;
            if ip.is_loopback() || ip.is_unspecified() {
                continue;
            }
            let octets = ip.octets();
            let is_link_local = octets[0] == 169 && octets[1] == 254;
            out.push(LocalNicInfo {
                name: iface.name,
                ip,
                netmask: v4.netmask,
                is_link_local,
            });
        }
    }
    out
}

/// Thread-safe registry of discovered LAN / Direct-Ethernet peers.
#[derive(Clone, Default)]
pub struct PeerRegistry {
    peers: Arc<RwLock<HashMap<String, DiscoveredPeer>>>,
}

impl PeerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn upsert(&self, ann: PeerAnnouncement) {
        let has_direct_ethernet = !ann.link_local_ips.is_empty();
        let peer = DiscoveredPeer {
            peer_id: ann.peer_id.clone(),
            hostname: ann.hostname,
            quic_port: ann.quic_port,
            web_port: ann.web_port,
            fingerprint_hex: ann.fingerprint_hex,
            ips: ann.ips,
            link_local_ips: ann.link_local_ips,
            last_seen: Instant::now(),
            has_direct_ethernet,
        };
        self.peers.write().await.insert(ann.peer_id, peer);
    }

    pub async fn list_active(&self) -> Vec<DiscoveredPeer> {
        let now = Instant::now();
        let mut map = self.peers.write().await;
        map.retain(|_, p| now.duration_since(p.last_seen) <= PEER_TTL);
        let mut list: Vec<DiscoveredPeer> = map.values().cloned().collect();
        list.sort_by(|a, b| {
            b.has_direct_ethernet
                .cmp(&a.has_direct_ethernet)
                .then_with(|| a.hostname.cmp(&b.hostname))
        });
        list
    }

    pub async fn find_by_query(&self, query: &str) -> Option<DiscoveredPeer> {
        let q = query.to_ascii_lowercase();
        let active = self.list_active().await;
        active.into_iter().find(|p| {
            p.peer_id.to_ascii_lowercase() == q
                || p.hostname.to_ascii_lowercase() == q
                || p.ips.iter().any(|ip| ip.to_string() == q)
                || p.link_local_ips.iter().any(|ip| ip.to_string() == q)
        })
    }
}

/// Spawns the hot-plug multi-NIC UDP multicast discovery listener and announcer.
pub fn spawn_discovery(
    self_peer_id: String,
    quic_port: u16,
    web_port: u16,
    fingerprint_hex: String,
    registry: PeerRegistry,
) {
    let hostname = hostname::get()
        .map(|h| h.to_string_lossy().to_string())
        .unwrap_or_else(|_| "unknown-pc".to_string());

    // Listener task
    let self_id_rx = self_peer_id.clone();
    let reg_rx = registry.clone();
    tokio::spawn(async move {
        let Ok(sock) = create_multicast_listener() else {
            return;
        };
        let mut joined: HashSet<Ipv4Addr> = HashSet::new();
        for nic in list_active_ipv4_nics() {
            if sock.join_multicast_v4(&DISCOVERY_MCAST_ADDR, &nic.ip).is_ok() {
                joined.insert(nic.ip);
            }
        }
        let _ = sock.set_nonblocking(true);
        let Ok(tokio_sock) = tokio::net::UdpSocket::from_std(sock) else {
            return;
        };

        let mut buf = [0u8; 4096];
        let mut rescan = tokio::time::interval(Duration::from_secs(3));
        loop {
            tokio::select! {
                _ = rescan.tick() => {
                    for nic in list_active_ipv4_nics() {
                        if !joined.contains(&nic.ip)
                            && tokio_sock.join_multicast_v4(DISCOVERY_MCAST_ADDR, nic.ip).is_ok()
                        {
                            joined.insert(nic.ip);
                        }
                    }
                }
                recv = tokio_sock.recv_from(&mut buf) => {
                    if let Ok((len, _src)) = recv
                        && let Ok(ann) = serde_json::from_slice::<PeerAnnouncement>(&buf[..len])
                        && ann.peer_id != self_id_rx
                    {
                        reg_rx.upsert(ann).await;
                    }
                }
            }
        }
    });

    // Announcer task (sends out of EVERY active IPv4 NIC)
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        let dest = SocketAddrV4::new(DISCOVERY_MCAST_ADDR, DISCOVERY_PORT);
        loop {
            interval.tick().await;
            let nics = list_active_ipv4_nics();
            if nics.is_empty() {
                continue;
            }
            let ips: Vec<Ipv4Addr> = nics.iter().filter(|n| !n.is_link_local).map(|n| n.ip).collect();
            let link_local_ips: Vec<Ipv4Addr> = nics.iter().filter(|n| n.is_link_local).map(|n| n.ip).collect();
            let ann = PeerAnnouncement {
                version: 1,
                peer_id: self_peer_id.clone(),
                hostname: hostname.clone(),
                quic_port,
                web_port,
                fingerprint_hex: fingerprint_hex.clone(),
                ips,
                link_local_ips,
            };
            let Ok(payload) = serde_json::to_vec(&ann) else {
                continue;
            };
            for nic in &nics {
                if let Ok(sock) = UdpSocket::bind(SocketAddrV4::new(nic.ip, 0)) {
                    let _ = sock.set_multicast_loop_v4(true);
                    let _ = sock.set_multicast_ttl_v4(1);
                    let _ = sock.send_to(&payload, dest);
                }
            }
        }
    });
}

fn create_multicast_listener() -> std::io::Result<UdpSocket> {
    let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    sock.set_reuse_address(true)?;
    let addr: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, DISCOVERY_PORT));
    sock.bind(&SockAddr::from(addr))?;
    Ok(sock.into())
}
