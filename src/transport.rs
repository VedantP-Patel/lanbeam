use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::sync::Arc;
use std::time::Duration;

use quinn::congestion::{BbrConfig, CubicConfig};
use quinn::{
    AckFrequencyConfig, ClientConfig, Connection, ConnectionError, Endpoint, MtuDiscoveryConfig,
    ServerConfig, TransportConfig, VarInt,
};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use tokio::sync::mpsc;

use crate::crypto::{FingerprintVerifier, NodeIdentity};
use crate::discovery::list_active_ipv4_nics;
use crate::error::{LanBeamError, Result};

/// Congestion control algorithm choice for QUIC transfers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum CongestionMode {
    Cubic,
    Bbr,
}

pub const ALPN_V5: &[u8] = b"lanbeam/5";
pub const ALPN_V4: &[u8] = b"lanbeam/4";
pub const ALPN_V3: &[u8] = b"lanbeam/3";
pub const ALPN_V2: &[u8] = b"lanbeam/2";
pub const ALPN_V1: &[u8] = b"lanbeam/1";
pub const ALPN_BENCH_V2: &[u8] = b"lanbeam/bench-v2";
pub const ALPN_BENCH: &[u8] = b"lanbeam/bench-v1";

/// Returns `true` if the QUIC connection negotiated `lanbeam/5` (striped + skip-identical resume).
pub fn negotiated_v5(conn: &Connection) -> bool {
    conn.handshake_data()
        .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|h| h.protocol)
        .is_some_and(|p| p == ALPN_V5)
}

/// Returns `true` if the QUIC connection negotiated the `lanbeam/4` on-demand striped protocol.
pub fn negotiated_v4(conn: &Connection) -> bool {
    conn.handshake_data()
        .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|h| h.protocol)
        .is_some_and(|p| p == ALPN_V4)
}

/// Returns `true` if the QUIC connection negotiated the `lanbeam/3` multi-connection striped protocol.
pub fn negotiated_v3(conn: &Connection) -> bool {
    conn.handshake_data()
        .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|h| h.protocol)
        .is_some_and(|p| p == ALPN_V3)
}

/// Returns `true` if the QUIC connection negotiated the `lanbeam/2` persistent pipelined protocol.
pub fn negotiated_v2(conn: &Connection) -> bool {
    conn.handshake_data()
        .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|h| h.protocol)
        .is_some_and(|p| p == ALPN_V2)
}

/// Returns `true` if the QUIC connection negotiated synthetic benchmark mode v2 (`lanbeam/bench-v2`).
pub fn negotiated_bench_v2(conn: &Connection) -> bool {
    conn.handshake_data()
        .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|h| h.protocol)
        .is_some_and(|p| p == ALPN_BENCH_V2)
}

/// Returns `true` if the QUIC connection negotiated any synthetic benchmark mode.
pub fn negotiated_bench(conn: &Connection) -> bool {
    conn.handshake_data()
        .and_then(|d| d.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .and_then(|h| h.protocol)
        .is_some_and(|p| p == ALPN_BENCH || p == ALPN_BENCH_V2)
}

/// Maps a `quinn::ConnectionError` (often hidden behind `"connection lost"`) into a detailed
/// `LanBeamError`, distinguishing wrong-PIN (`401`) rejections from transient UDP/offload drops.
pub fn map_quinn_connection_error(stage: &str, err: &ConnectionError) -> LanBeamError {
    match err {
        ConnectionError::ApplicationClosed(ac) if ac.error_code == VarInt::from_u32(401) => {
            LanBeamError::AuthFailed
        }
        ConnectionError::ApplicationClosed(ac) if ac.error_code == VarInt::from_u32(507) => {
            let reason = String::from_utf8_lossy(&ac.reason);
            LanBeamError::Protocol(format!("Receiver rejected: {reason}"))
        }
        ConnectionError::ApplicationClosed(ac) => {
            let reason = String::from_utf8_lossy(&ac.reason);
            if reason.is_empty() {
                LanBeamError::TransientTransport(format!(
                    "{stage}: peer closed QUIC connection (code {})",
                    ac.error_code
                ))
            } else {
                LanBeamError::TransientTransport(format!(
                    "{stage}: peer closed QUIC connection (code {}): {reason}",
                    ac.error_code
                ))
            }
        }
        ConnectionError::ConnectionClosed(cc) => {
            let reason = String::from_utf8_lossy(&cc.reason);
            LanBeamError::TransientTransport(format!(
                "{stage}: QUIC transport closed ({}): {reason}",
                cc.error_code
            ))
        }
        ConnectionError::TimedOut => LanBeamError::TransientTransport(format!(
            "{stage}: QUIC timed out (UDP packets dropped by firewall, Wi-Fi/Ethernet filter, or NIC USO offload)"
        )),
        ConnectionError::Reset => {
            LanBeamError::TransientTransport(format!("{stage}: peer reset QUIC connection"))
        }
        ConnectionError::LocallyClosed => {
            LanBeamError::TransientTransport(format!("{stage}: local QUIC connection closed"))
        }
        ConnectionError::TransportError(te) => {
            LanBeamError::TransientTransport(format!("{stage}: QUIC transport error: {te}"))
        }
        other => LanBeamError::Protocol(format!("{stage}: {other}")),
    }
}

/// Builds a high-throughput `TransportConfig` tuned for 1Gbps–10Gbps LANs.
/// When `safe_udp` is `true`, disables UDP Segmentation Offload (USO/GSO) and PMTU probing
/// and keeps RFC-safe `initial_mtu(1200)` for buggy Windows NIC/filter drivers.
pub fn build_tuned_transport_with(cc: CongestionMode, safe_udp: bool) -> Arc<TransportConfig> {
    let mut cfg = TransportConfig::default();
    cfg.max_concurrent_bidi_streams(VarInt::from_u32(128));
    cfg.max_concurrent_uni_streams(VarInt::from_u32(128));
    cfg.stream_receive_window(VarInt::from_u32(32 * 1024 * 1024));
    cfg.receive_window(VarInt::from_u32(128 * 1024 * 1024));
    cfg.send_window(128 * 1024 * 1024);
    cfg.send_fairness(false);
    cfg.initial_mtu(1200);
    cfg.initial_rtt(Duration::from_millis(2));
    cfg.packet_threshold(6);
    cfg.enable_segmentation_offload(!safe_udp);

    if safe_udp {
        cfg.mtu_discovery_config(None);
    } else {
        let mut mtu_cfg = MtuDiscoveryConfig::default();
        mtu_cfg.upper_bound(1472);
        cfg.mtu_discovery_config(Some(mtu_cfg));
    }

    let mut ack_cfg = AckFrequencyConfig::default();
    ack_cfg.ack_eliciting_threshold(VarInt::from_u32(16));
    ack_cfg.max_ack_delay(Some(Duration::from_millis(2)));
    ack_cfg.reordering_threshold(VarInt::from_u32(8));
    cfg.ack_frequency_config(Some(ack_cfg));

    cfg.keep_alive_interval(Some(Duration::from_secs(5)));
    if let Ok(idle) = Duration::from_secs(30).try_into() {
        cfg.max_idle_timeout(Some(idle));
    }
    match cc {
        CongestionMode::Cubic => {
            let mut cubic = CubicConfig::default();
            cubic.initial_window(512 * 1024);
            cfg.congestion_controller_factory(Arc::new(cubic));
        }
        CongestionMode::Bbr => {
            cfg.congestion_controller_factory(Arc::new(BbrConfig::default()));
        }
    }
    Arc::new(cfg)
}

pub fn build_tuned_transport(cc: CongestionMode) -> Arc<TransportConfig> {
    build_tuned_transport_with(cc, false)
}

/// Creates a UDP socket with up to 16 MiB send/receive buffers to prevent burst drops at 1Gbps–10Gbps.
pub fn create_tuned_udp_socket(bind_addr: SocketAddr) -> std::io::Result<UdpSocket> {
    let domain = if bind_addr.is_ipv4() {
        Domain::IPV4
    } else {
        Domain::IPV6
    };
    let sock = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    for sz in [16 * 1024 * 1024, 8 * 1024 * 1024, 4 * 1024 * 1024] {
        if sock.set_recv_buffer_size(sz).is_ok() {
            break;
        }
    }
    for sz in [16 * 1024 * 1024, 8 * 1024 * 1024, 4 * 1024 * 1024] {
        if sock.set_send_buffer_size(sz).is_ok() {
            break;
        }
    }
    sock.bind(&SockAddr::from(bind_addr))?;
    let std_sock: UdpSocket = sock.into();
    crate::win_sys::disable_udp_connreset(&std_sock);
    Ok(std_sock)
}

/// Prioritizes hardware-accelerated AES-128-GCM-SHA256 (10 rounds vs 14 in AES-256) for TLS 1.3 QUIC.
fn lanbeam_crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    let mut provider = rustls::crypto::ring::default_provider();
    provider.cipher_suites = vec![
        rustls::crypto::ring::cipher_suite::TLS13_AES_128_GCM_SHA256,
        rustls::crypto::ring::cipher_suite::TLS13_AES_256_GCM_SHA384,
        rustls::crypto::ring::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
    ];
    Arc::new(provider)
}

fn build_server_config(identity: &NodeIdentity, cc: CongestionMode) -> Result<ServerConfig> {
    let mut tls_cfg = rustls::ServerConfig::builder_with_provider(lanbeam_crypto_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| LanBeamError::Protocol(format!("tls server config: {e}")))?
        .with_no_client_auth()
        .with_single_cert(vec![identity.cert_der.clone()], identity.private_key())
        .map_err(|e| LanBeamError::Protocol(format!("tls cert load: {e}")))?;
    tls_cfg.alpn_protocols = vec![
        ALPN_V5.to_vec(),
        ALPN_V4.to_vec(),
        ALPN_V3.to_vec(),
        ALPN_V2.to_vec(),
        ALPN_V1.to_vec(),
        ALPN_BENCH_V2.to_vec(),
        ALPN_BENCH.to_vec(),
    ];

    let quic_crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls_cfg)
        .map_err(|e| LanBeamError::Protocol(format!("quic server crypto: {e}")))?;
    let mut server_cfg = ServerConfig::with_crypto(Arc::new(quic_crypto));
    server_cfg.transport_config(build_tuned_transport(cc));
    Ok(server_cfg)
}

fn build_client_config(
    expected_fp: Option<[u8; 32]>,
    cc: CongestionMode,
    alpns: Vec<Vec<u8>>,
    safe_udp: bool,
) -> Result<ClientConfig> {
    let verifier = Arc::new(FingerprintVerifier::new(expected_fp));
    let mut tls_cfg = rustls::ClientConfig::builder_with_provider(lanbeam_crypto_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| LanBeamError::Protocol(format!("tls client config: {e}")))?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    tls_cfg.alpn_protocols = alpns;

    let quic_crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls_cfg)
        .map_err(|e| LanBeamError::Protocol(format!("quic client crypto: {e}")))?;
    let mut client_cfg = ClientConfig::new(Arc::new(quic_crypto));
    client_cfg.transport_config(build_tuned_transport_with(cc, safe_udp));
    Ok(client_cfg)
}

fn spawn_accept_loop(
    ep: Endpoint,
    tx: mpsc::Sender<Connection>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(incoming) = ep.accept().await {
            let tx_inner = tx.clone();
            tokio::spawn(async move {
                if let Ok(conn) = incoming.await {
                    let _ = tx_inner.send(conn).await;
                }
            });
        }
    })
}

/// Starts per-interface QUIC servers (avoiding Windows `0.0.0.0` `IP_PKTINFO` `WSAEINVAL` 10022)
/// with automatic hot-plug NIC watching, and forwards accepted `quinn::Connection`s to a single MPSC channel.
/// Returns `(bound_port, incoming_connections_rx)`.
pub fn start_quic_servers(
    identity: &NodeIdentity,
    preferred_port: u16,
    cc: CongestionMode,
) -> Result<(u16, mpsc::Receiver<Connection>)> {
    let server_cfg = build_server_config(identity, cc)?;
    let (tx, rx) = mpsc::channel::<Connection>(32);

    let mut bind_ips: Vec<Ipv4Addr> = list_active_ipv4_nics().into_iter().map(|n| n.ip).collect();
    if !bind_ips.contains(&Ipv4Addr::LOCALHOST) {
        bind_ips.push(Ipv4Addr::LOCALHOST);
    }

    // Bind the first socket to determine the actual port (if preferred_port is busy, fall back to 0)
    let first_ip = bind_ips[0];
    let first_sock = create_tuned_udp_socket(SocketAddr::V4(SocketAddrV4::new(first_ip, preferred_port)))
        .or_else(|_| create_tuned_udp_socket(SocketAddr::V4(SocketAddrV4::new(first_ip, 0))))?;
    let actual_port = first_sock.local_addr()?.port();

    let runtime = quinn::default_runtime().ok_or_else(|| LanBeamError::Protocol("no async runtime".into()))?;
    let mut active: HashMap<Ipv4Addr, (Endpoint, tokio::task::JoinHandle<()>)> = HashMap::new();

    let first_ep = Endpoint::new(
        quinn::EndpointConfig::default(),
        Some(server_cfg.clone()),
        first_sock,
        runtime.clone(),
    )?;
    let first_handle = spawn_accept_loop(first_ep.clone(), tx.clone());
    active.insert(first_ip, (first_ep, first_handle));

    for ip in bind_ips.into_iter().skip(1) {
        if let Ok(sock) = create_tuned_udp_socket(SocketAddr::V4(SocketAddrV4::new(ip, actual_port)))
            && let Ok(ep) = Endpoint::new(
                quinn::EndpointConfig::default(),
                Some(server_cfg.clone()),
                sock,
                runtime.clone(),
            )
        {
            let h = spawn_accept_loop(ep.clone(), tx.clone());
            active.insert(ip, (ep, h));
        }
    }

    // Watch for hot-plugged NICs (e.g. Direct Ethernet cable plugged in after startup)
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(3));
        interval.tick().await;
        loop {
            interval.tick().await;
            if tx.is_closed() {
                break;
            }
            let mut desired: HashSet<Ipv4Addr> = list_active_ipv4_nics().into_iter().map(|n| n.ip).collect();
            desired.insert(Ipv4Addr::LOCALHOST);

            active.retain(|ip, (ep, handle)| {
                if desired.contains(ip) {
                    true
                } else {
                    ep.close(0u32.into(), b"nic-removed");
                    handle.abort();
                    false
                }
            });

            for ip in desired {
                if active.contains_key(&ip) {
                    continue;
                }
                if let Ok(sock) = create_tuned_udp_socket(SocketAddr::V4(SocketAddrV4::new(ip, actual_port)))
                    && let Ok(ep) = Endpoint::new(
                        quinn::EndpointConfig::default(),
                        Some(server_cfg.clone()),
                        sock,
                        runtime.clone(),
                    )
                {
                    let h = spawn_accept_loop(ep.clone(), tx.clone());
                    active.insert(ip, (ep, h));
                }
            }
        }
    });

    Ok((actual_port, rx))
}

/// Infers the best local bind IP for `peer_ip` to avoid Windows `0.0.0.0` multi-NIC routing issues.
pub fn infer_local_bind_ip(peer_ip: Ipv4Addr) -> Option<Ipv4Addr> {
    if peer_ip.is_loopback() {
        return Some(Ipv4Addr::LOCALHOST);
    }
    let nics = list_active_ipv4_nics();
    if peer_ip.is_link_local() {
        return nics.iter().find(|n| n.is_link_local).map(|n| n.ip);
    }
    let peer_u32 = u32::from(peer_ip);
    nics.iter()
        .find(|n| !n.is_link_local && (u32::from(n.ip) & u32::from(n.netmask)) == (peer_u32 & u32::from(n.netmask)))
        .map(|n| n.ip)
}

/// Connects to a peer QUIC endpoint, binding directly to `local_bind_ip` when known
/// to bypass Windows multi-NIC `IP_PKTINFO` `WSAEINVAL` errors.
#[cfg_attr(not(test), allow(dead_code))]
pub async fn connect_to_peer(
    peer_ip: Ipv4Addr,
    quic_port: u16,
    local_bind_ip: Option<Ipv4Addr>,
    expected_fp: Option<[u8; 32]>,
    cc: CongestionMode,
) -> Result<(Endpoint, Connection)> {
    connect_to_peer_with_alpn(
        peer_ip,
        quic_port,
        local_bind_ip,
        expected_fp,
        cc,
        vec![
            ALPN_V5.to_vec(),
            ALPN_V4.to_vec(),
            ALPN_V3.to_vec(),
            ALPN_V2.to_vec(),
            ALPN_V1.to_vec(),
        ],
    )
    .await
}

/// Ephemeral receiver-side QUIC endpoints bound on extra UDP ports so multi-connection transfers
/// get independent OS socket buffers and Quinn driver tasks without competing on one UDP socket.
pub struct ExtraQuicEndpoints {
    pub ports: Vec<u16>,
    endpoints: Vec<Endpoint>,
    handles: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for ExtraQuicEndpoints {
    fn drop(&mut self) {
        for h in self.handles.drain(..) {
            h.abort();
        }
        for ep in self.endpoints.drain(..) {
            ep.close(0u32.into(), b"session-done");
        }
    }
}

/// Binds up to `count` ephemeral UDP endpoints on `bind_ip`, forwarding accepted QUIC connections.
pub fn bind_extra_quic_endpoints(
    identity: &NodeIdentity,
    bind_ip: Ipv4Addr,
    count: usize,
    cc: CongestionMode,
) -> Result<(ExtraQuicEndpoints, mpsc::Receiver<Connection>)> {
    let server_cfg = build_server_config(identity, cc)?;
    let (tx, rx) = mpsc::channel::<Connection>(32);
    let runtime =
        quinn::default_runtime().ok_or_else(|| LanBeamError::Protocol("no async runtime".into()))?;
    let mut ports = Vec::with_capacity(count);
    let mut endpoints = Vec::with_capacity(count);
    let mut handles = Vec::with_capacity(count);

    for _ in 0..count {
        if let Ok(sock) = create_tuned_udp_socket(SocketAddr::V4(SocketAddrV4::new(bind_ip, 0)))
            && let Ok(port) = sock.local_addr().map(|a| a.port())
            && let Ok(ep) = Endpoint::new(
                quinn::EndpointConfig::default(),
                Some(server_cfg.clone()),
                sock,
                runtime.clone(),
            )
        {
            handles.push(spawn_accept_loop(ep.clone(), tx.clone()));
            ports.push(port);
            endpoints.push(ep);
        }
    }

    Ok((
        ExtraQuicEndpoints {
            ports,
            endpoints,
            handles,
        },
        rx,
    ))
}

pub async fn connect_to_peer_with_alpn(
    peer_ip: Ipv4Addr,
    quic_port: u16,
    local_bind_ip: Option<Ipv4Addr>,
    expected_fp: Option<[u8; 32]>,
    cc: CongestionMode,
    alpns: Vec<Vec<u8>>,
) -> Result<(Endpoint, Connection)> {
    connect_to_peer_with_options(peer_ip, quic_port, local_bind_ip, expected_fp, cc, alpns, false)
        .await
}

pub async fn connect_to_peer_with_options(
    peer_ip: Ipv4Addr,
    quic_port: u16,
    local_bind_ip: Option<Ipv4Addr>,
    expected_fp: Option<[u8; 32]>,
    cc: CongestionMode,
    alpns: Vec<Vec<u8>>,
    safe_udp: bool,
) -> Result<(Endpoint, Connection)> {
    let bind_ip = local_bind_ip
        .or_else(|| infer_local_bind_ip(peer_ip))
        .unwrap_or(Ipv4Addr::UNSPECIFIED);
    let sock = create_tuned_udp_socket(SocketAddr::V4(SocketAddrV4::new(bind_ip, 0)))?;
    let runtime = quinn::default_runtime().ok_or_else(|| LanBeamError::Protocol("no async runtime".into()))?;
    let mut endpoint = Endpoint::new(quinn::EndpointConfig::default(), None, sock, runtime)?;
    endpoint.set_default_client_config(build_client_config(expected_fp, cc, alpns, safe_udp)?);

    let target = SocketAddr::V4(SocketAddrV4::new(peer_ip, quic_port));
    let conn = endpoint
        .connect(target, "lanbeam.local")
        .map_err(|e| LanBeamError::PeerUnreachable(format!("{target}: {e}")))?
        .await
        .map_err(|e| LanBeamError::PeerUnreachable(format!("{target}: {e}")))?;

    Ok((endpoint, conn))
}

pub async fn connect_with_options_fallback(
    routes: &[(Ipv4Addr, Option<Ipv4Addr>)],
    quic_port: u16,
    expected_fp: Option<[u8; 32]>,
    cc: CongestionMode,
    safe_udp: bool,
) -> Result<(Ipv4Addr, Endpoint, Connection)> {
    connect_with_alpn_and_options_fallback(
        routes,
        quic_port,
        expected_fp,
        cc,
        vec![
            ALPN_V5.to_vec(),
            ALPN_V4.to_vec(),
            ALPN_V3.to_vec(),
            ALPN_V2.to_vec(),
            ALPN_V1.to_vec(),
        ],
        safe_udp,
    )
    .await
}

pub async fn connect_with_alpn_fallback(
    routes: &[(Ipv4Addr, Option<Ipv4Addr>)],
    quic_port: u16,
    expected_fp: Option<[u8; 32]>,
    cc: CongestionMode,
    alpns: Vec<Vec<u8>>,
) -> Result<(Ipv4Addr, Endpoint, Connection)> {
    connect_with_alpn_and_options_fallback(routes, quic_port, expected_fp, cc, alpns, false).await
}

pub async fn connect_with_alpn_and_options_fallback(
    routes: &[(Ipv4Addr, Option<Ipv4Addr>)],
    quic_port: u16,
    expected_fp: Option<[u8; 32]>,
    cc: CongestionMode,
    alpns: Vec<Vec<u8>>,
    safe_udp: bool,
) -> Result<(Ipv4Addr, Endpoint, Connection)> {
    if routes.is_empty() {
        return Err(LanBeamError::PeerUnreachable("No candidate routes available".into()));
    }
    let mut last_err = None;
    let use_timeout = routes.len() > 1;
    for &(peer_ip, local_bind) in routes {
        let fut = connect_to_peer_with_options(
            peer_ip,
            quic_port,
            local_bind,
            expected_fp,
            cc,
            alpns.clone(),
            safe_udp,
        );
        let attempt = if use_timeout {
            match tokio::time::timeout(Duration::from_millis(3500), fut).await {
                Ok(res) => res,
                Err(_) => Err(LanBeamError::PeerUnreachable(format!(
                    "{peer_ip}:{quic_port}: connection timed out"
                ))),
            }
        } else {
            fut.await
        };
        match attempt {
            Ok((ep, conn)) => return Ok((peer_ip, ep, conn)),
            Err(e) => {
                tracing::warn!("Route {peer_ip}:{quic_port} failed ({e}); trying fallback...");
                last_err = Some(e);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| LanBeamError::PeerUnreachable("All routes failed".into())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use quinn::ApplicationClose;

    #[test]
    fn format_quinn_connection_error_formats_inner_variants() {
        let pin_err = map_quinn_connection_error(
            "PAKE",
            &ConnectionError::ApplicationClosed(ApplicationClose {
                error_code: VarInt::from_u32(401),
                reason: bytes::Bytes::from_static(b"Invalid Pairing PIN"),
            }),
        );
        assert!(matches!(pin_err, LanBeamError::AuthFailed));

        let timeout_err = map_quinn_connection_error("manifest", &ConnectionError::TimedOut);
        assert!(timeout_err.is_transient_quic_drop());
        assert!(timeout_err.to_string().contains("QUIC timed out"));

        let reset_err = map_quinn_connection_error("data", &ConnectionError::Reset);
        assert!(reset_err.is_transient_quic_drop());
        assert!(reset_err.to_string().contains("reset"));
    }
}
