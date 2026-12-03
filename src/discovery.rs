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
    #[serde(default)]
    pub observed_ips: Vec<Ipv4Addr>,
    #[serde(skip)]
    pub last_seen: Instant,
    pub has_direct_ethernet: bool,
}

impl DiscoveredPeer {
    /// Returns an ordered, deduplicated list of `(peer_ip, optional_local_bind_ip)` candidate routes,
    /// prioritizing Direct Ethernet (`169.254.x.x`), then same-subnet LAN, then fallback IPs.
    pub fn candidate_routes(&self, local_nics: &[LocalNicInfo]) -> Vec<(Ipv4Addr, Option<Ipv4Addr>)> {
        let mut routes: Vec<(Ipv4Addr, Option<Ipv4Addr>)> = Vec::new();
        let mut push_unique = |peer_ip: Ipv4Addr, local_bind: Option<Ipv4Addr>| {
            let entry = (peer_ip, local_bind);
            if !routes.contains(&entry) {
                routes.push(entry);
            }
        };

        // 1. Prefer Direct Ethernet (169.254.x.x) if both sides have one (observed source first)
        let mut ll_peers: Vec<Ipv4Addr> = Vec::new();
        for &ip in &self.observed_ips {
            if ip.is_link_local() && !ll_peers.contains(&ip) {
                ll_peers.push(ip);
            }
        }
        for &ip in &self.link_local_ips {
            if !ll_peers.contains(&ip) {
                ll_peers.push(ip);
            }
        }
        for local_ll in local_nics.iter().filter(|n| n.is_link_local) {
            for &peer_ll in &ll_peers {
                push_unique(peer_ll, Some(local_ll.ip));
            }
        }

        // 2. Prefer same-subnet wired/LAN IP (observed source first)
        for local in local_nics.iter().filter(|n| !n.is_link_local) {
            let l_u32 = u32::from(local.ip);
            let mask_u32 = u32::from(local.netmask);
            for &peer_ip in self.observed_ips.iter().chain(self.ips.iter()) {
                if !peer_ip.is_link_local()
                    && (u32::from(peer_ip) & mask_u32) == (l_u32 & mask_u32)
                {
                    push_unique(peer_ip, Some(local.ip));
                }
            }
        }

        // 3. Fallback to observed and advertised IPs without explicit bind
        for &ip in self
            .observed_ips
            .iter()
            .chain(self.ips.iter())
            .chain(self.link_local_ips.iter())
        {
            push_unique(ip, None);
        }

        routes
    }

    /// Selects the fastest reachable `(peer_ip, optional_local_bind_ip)` pair,
    /// prioritizing `169.254.x.x` Direct Ethernet over Wi-Fi/LAN.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn best_route(&self, local_nics: &[LocalNicInfo]) -> Option<(Ipv4Addr, Option<Ipv4Addr>)> {
        self.candidate_routes(local_nics).into_iter().next()
    }

    /// Returns `true` if this peer announcement originated from another process on the same host.
    pub fn is_self_host(&self, local_hostname: &str, local_nics: &[LocalNicInfo]) -> bool {
        if !self.hostname.eq_ignore_ascii_case(local_hostname) {
            return false;
        }
        let local_ips: HashSet<Ipv4Addr> = local_nics.iter().map(|n| n.ip).collect();
        let mut any_ip = false;
        for ip in self.ips.iter().chain(self.link_local_ips.iter()) {
            any_ip = true;
            if !local_ips.contains(ip) && !ip.is_loopback() {
                return false;
            }
        }
        any_ip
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

/// Enumerates all operationally-up non-loopback IPv4 interfaces (including `169.254.x.x` APIPA).
pub fn list_active_ipv4_nics() -> Vec<LocalNicInfo> {
    let Ok(addrs) = get_if_addrs() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for iface in addrs {
        if iface.is_loopback() || !iface.is_oper_up() {
            continue;
        }
        if let IfAddr::V4(v4) = iface.addr {
            let ip = v4.ip;
            if ip.is_loopback() || ip.is_unspecified() {
                continue;
            }
            let is_link_local = ip.is_link_local();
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

    pub async fn upsert(&self, ann: PeerAnnouncement, src_ip: Option<Ipv4Addr>) {
        if ann.version != 1 || (ann.quic_port == 0 && ann.web_port == 0) {
            return;
        }
        let now = Instant::now();
        let mut map = self.peers.write().await;
        let mut observed_ips = map
            .get(&ann.peer_id)
            .filter(|existing| now.duration_since(existing.last_seen) <= PEER_TTL)
            .map(|existing| existing.observed_ips.clone())
            .unwrap_or_default();
        if let Some(ip) = src_ip
            && !ip.is_unspecified()
        {
            observed_ips.retain(|&existing| existing != ip);
            observed_ips.insert(0, ip);
            observed_ips.truncate(8);
        }
        let has_direct_ethernet =
            !ann.link_local_ips.is_empty() || observed_ips.iter().any(|ip| ip.is_link_local());
        let peer = DiscoveredPeer {
            peer_id: ann.peer_id.clone(),
            hostname: ann.hostname,
            quic_port: ann.quic_port,
            web_port: ann.web_port,
            fingerprint_hex: ann.fingerprint_hex,
            ips: ann.ips,
            link_local_ips: ann.link_local_ips,
            observed_ips,
            last_seen: now,
            has_direct_ethernet,
        };
        map.insert(ann.peer_id, peer);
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

pub fn local_hostname() -> String {
    hostname::get()
        .map(|h| h.to_string_lossy().to_string())
        .unwrap_or_else(|_| "unknown-pc".to_string())
}

/// Spawns the hot-plug multi-NIC UDP multicast discovery listener and announcer.
pub fn spawn_discovery(
    self_peer_id: String,
    quic_port: u16,
    web_port: u16,
    fingerprint_hex: String,
    registry: PeerRegistry,
) {
    let hostname = local_hostname();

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
                    let current_nics = list_active_ipv4_nics();
                    let active_ips: HashSet<Ipv4Addr> = current_nics.iter().map(|n| n.ip).collect();
                    joined.retain(|ip| active_ips.contains(ip));
                    for nic in current_nics {
                        if !joined.contains(&nic.ip)
                            && tokio_sock.join_multicast_v4(DISCOVERY_MCAST_ADDR, nic.ip).is_ok()
                        {
                            joined.insert(nic.ip);
                        }
                    }
                }
                recv = tokio_sock.recv_from(&mut buf) => {
                    if let Ok((len, src)) = recv
                        && let Ok(ann) = serde_json::from_slice::<PeerAnnouncement>(&buf[..len])
                        && ann.peer_id != self_id_rx
                    {
                        let src_ip = match src {
                            SocketAddr::V4(v4) => Some(*v4.ip()),
                            SocketAddr::V6(_) => None,
                        };
                        reg_rx.upsert(ann, src_ip).await;
                    }
                }
            }
        }
    });

    // Only server modes (receive / web) should announce themselves on the network
    if quic_port == 0 && web_port == 0 {
        return;
    }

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
                if let Ok(s2) = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))
                    && s2.bind(&SockAddr::from(SocketAddrV4::new(nic.ip, 0))).is_ok()
                {
                    let _ = s2.set_multicast_if_v4(&nic.ip);
                    let _ = s2.set_multicast_loop_v4(true);
                    let _ = s2.set_multicast_ttl_v4(1);
                    let mask_u32 = u32::from(nic.netmask);
                    let has_bcast = mask_u32 != 0 && mask_u32 != u32::MAX;
                    let bcast_ip = Ipv4Addr::from(u32::from(nic.ip) | !mask_u32);
                    if has_bcast && bcast_ip != nic.ip {
                        let _ = s2.set_broadcast(true);
                    }
                    let sock: UdpSocket = s2.into();
                    let _ = sock.send_to(&payload, dest);
                    if has_bcast && bcast_ip != nic.ip {
                        let _ = sock.send_to(&payload, SocketAddrV4::new(bcast_ip, DISCOVERY_PORT));
                    }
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
    let std_sock: UdpSocket = sock.into();
    crate::win_sys::disable_udp_connreset(&std_sock);
    Ok(std_sock)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidate_routes_prioritizes_direct_ethernet_then_subnet() {
        let local_nics = vec![
            LocalNicInfo {
                name: "Wi-Fi".into(),
                ip: Ipv4Addr::new(172, 31, 118, 236),
                netmask: Ipv4Addr::new(255, 255, 255, 0),
                is_link_local: false,
            },
            LocalNicInfo {
                name: "Ethernet".into(),
                ip: Ipv4Addr::new(169, 254, 222, 38),
                netmask: Ipv4Addr::new(255, 255, 0, 0),
                is_link_local: true,
            },
        ];
        let peer = DiscoveredPeer {
            peer_id: "peer1".into(),
            hostname: "PeerPC".into(),
            quic_port: 53319,
            web_port: 8080,
            fingerprint_hex: "00".repeat(32),
            ips: vec![Ipv4Addr::new(172, 31, 118, 180)],
            link_local_ips: vec![Ipv4Addr::new(169, 254, 10, 20)],
            observed_ips: vec![Ipv4Addr::new(172, 31, 118, 180)],
            last_seen: Instant::now(),
            has_direct_ethernet: true,
        };

        let routes = peer.candidate_routes(&local_nics);
        assert_eq!(
            routes[0],
            (Ipv4Addr::new(169, 254, 10, 20), Some(Ipv4Addr::new(169, 254, 222, 38)))
        );
        assert_eq!(
            routes[1],
            (Ipv4Addr::new(172, 31, 118, 180), Some(Ipv4Addr::new(172, 31, 118, 236)))
        );
        assert_eq!(peer.best_route(&local_nics), Some(routes[0]));
    }

    #[tokio::test]
    async fn registry_ignores_zero_port_scanner_beacons() {
        let reg = PeerRegistry::new();
        reg.upsert(
            PeerAnnouncement {
                version: 1,
                peer_id: "scanner".into(),
                hostname: "Scanner".into(),
                quic_port: 0,
                web_port: 0,
                fingerprint_hex: "00".repeat(32),
                ips: vec![Ipv4Addr::new(172, 31, 118, 200)],
                link_local_ips: vec![],
            },
            Some(Ipv4Addr::new(172, 31, 118, 200)),
        )
        .await;
        assert!(reg.list_active().await.is_empty());
    }

    #[test]
    fn self_host_detection_matches_local_hostname_and_ips() {
        let local_nics = vec![LocalNicInfo {
            name: "Wi-Fi".into(),
            ip: Ipv4Addr::new(172, 31, 118, 236),
            netmask: Ipv4Addr::new(255, 255, 255, 0),
            is_link_local: false,
        }];
        let self_peer = DiscoveredPeer {
            peer_id: "self1".into(),
            hostname: "MyLaptop".into(),
            quic_port: 53319,
            web_port: 8080,
            fingerprint_hex: "00".repeat(32),
            ips: vec![Ipv4Addr::new(172, 31, 118, 236)],
            link_local_ips: vec![],
            observed_ips: vec![],
            last_seen: Instant::now(),
            has_direct_ethernet: false,
        };
        assert!(self_peer.is_self_host("mylaptop", &local_nics));
        assert!(!self_peer.is_self_host("OtherPC", &local_nics));
    }
}
