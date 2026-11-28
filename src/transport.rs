use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, UdpSocket};
use std::sync::Arc;
use std::time::Duration;

use quinn::congestion::{BbrConfig, CubicConfig};
use quinn::{ClientConfig, Connection, Endpoint, ServerConfig, TransportConfig, VarInt};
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

/// Builds a high-throughput `TransportConfig` tuned for 1Gbps–10Gbps LANs.
pub fn build_tuned_transport(cc: CongestionMode) -> Arc<TransportConfig> {
    let mut cfg = TransportConfig::default();
    cfg.max_concurrent_bidi_streams(VarInt::from_u32(128));
    cfg.max_concurrent_uni_streams(VarInt::from_u32(128));
    cfg.stream_receive_window(VarInt::from_u32(16 * 1024 * 1024));
    cfg.receive_window(VarInt::from_u32(64 * 1024 * 1024));
    cfg.send_window(64 * 1024 * 1024);
    cfg.keep_alive_interval(Some(Duration::from_secs(5)));
    if let Ok(idle) = Duration::from_secs(30).try_into() {
        cfg.max_idle_timeout(Some(idle));
    }
    match cc {
        CongestionMode::Cubic => {
            cfg.congestion_controller_factory(Arc::new(CubicConfig::default()));
        }
        CongestionMode::Bbr => {
            cfg.congestion_controller_factory(Arc::new(BbrConfig::default()));
        }
    }
    Arc::new(cfg)
}

/// Creates a UDP socket with 8 MiB send/receive buffers to prevent burst drops at 1Gbps–10Gbps.
pub fn create_tuned_udp_socket(bind_addr: SocketAddr) -> std::io::Result<UdpSocket> {
    let domain = if bind_addr.is_ipv4() {
        Domain::IPV4
    } else {
        Domain::IPV6
    };
    let sock = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    let _ = sock.set_recv_buffer_size(8 * 1024 * 1024);
    let _ = sock.set_send_buffer_size(8 * 1024 * 1024);
    sock.bind(&SockAddr::from(bind_addr))?;
    Ok(sock.into())
}

fn build_server_config(identity: &NodeIdentity, cc: CongestionMode) -> Result<ServerConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| LanBeamError::Protocol(format!("tls server config: {e}")))?
        .with_no_client_auth()
        .with_single_cert(vec![identity.cert_der.clone()], identity.private_key())
        .map_err(|e| LanBeamError::Protocol(format!("tls cert load: {e}")))?;

    let quic_crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls_cfg)
        .map_err(|e| LanBeamError::Protocol(format!("quic server crypto: {e}")))?;
    let mut server_cfg = ServerConfig::with_crypto(Arc::new(quic_crypto));
    server_cfg.transport_config(build_tuned_transport(cc));
    Ok(server_cfg)
}

fn build_client_config(expected_fp: Option<[u8; 32]>, cc: CongestionMode) -> Result<ClientConfig> {
    let verifier = Arc::new(FingerprintVerifier::new(expected_fp));
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| LanBeamError::Protocol(format!("tls client config: {e}")))?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();

    let quic_crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls_cfg)
        .map_err(|e| LanBeamError::Protocol(format!("quic client crypto: {e}")))?;
    let mut client_cfg = ClientConfig::new(Arc::new(quic_crypto));
    client_cfg.transport_config(build_tuned_transport(cc));
    Ok(client_cfg)
}

/// Starts per-interface QUIC servers (avoiding Windows `0.0.0.0` `IP_PKTINFO` `WSAEINVAL` 10022)
/// and forwards accepted `quinn::Connection`s to a single MPSC channel.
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

    let mut endpoints = Vec::new();
    let runtime = quinn::default_runtime().ok_or_else(|| LanBeamError::Protocol("no async runtime".into()))?;

    let first_ep = Endpoint::new(
        quinn::EndpointConfig::default(),
        Some(server_cfg.clone()),
        first_sock,
        runtime.clone(),
    )?;
    endpoints.push(first_ep);

    for ip in bind_ips.into_iter().skip(1) {
        if let Ok(sock) = create_tuned_udp_socket(SocketAddr::V4(SocketAddrV4::new(ip, actual_port)))
            && let Ok(ep) = Endpoint::new(
                quinn::EndpointConfig::default(),
                Some(server_cfg.clone()),
                sock,
                runtime.clone(),
            )
        {
            endpoints.push(ep);
        }
    }

    for ep in endpoints {
        let tx_clone = tx.clone();
        tokio::spawn(async move {
            while let Some(incoming) = ep.accept().await {
                let tx_inner = tx_clone.clone();
                tokio::spawn(async move {
                    if let Ok(conn) = incoming.await {
                        let _ = tx_inner.send(conn).await;
                    }
                });
            }
        });
    }

    Ok((actual_port, rx))
}

/// Connects to a peer QUIC endpoint, binding directly to `local_bind_ip` when known
/// to bypass Windows multi-NIC `IP_PKTINFO` `WSAEINVAL` errors.
pub async fn connect_to_peer(
    peer_ip: Ipv4Addr,
    quic_port: u16,
    local_bind_ip: Option<Ipv4Addr>,
    expected_fp: Option<[u8; 32]>,
    cc: CongestionMode,
) -> Result<(Endpoint, Connection)> {
    let bind_ip = local_bind_ip.unwrap_or_else(|| {
        if peer_ip.is_loopback() {
            Ipv4Addr::LOCALHOST
        } else {
            Ipv4Addr::UNSPECIFIED
        }
    });
    let sock = create_tuned_udp_socket(SocketAddr::V4(SocketAddrV4::new(bind_ip, 0)))?;
    let runtime = quinn::default_runtime().ok_or_else(|| LanBeamError::Protocol("no async runtime".into()))?;
    let mut endpoint = Endpoint::new(quinn::EndpointConfig::default(), None, sock, runtime)?;
    endpoint.set_default_client_config(build_client_config(expected_fp, cc)?);

    let target = SocketAddr::V4(SocketAddrV4::new(peer_ip, quic_port));
    let conn = endpoint
        .connect(target, "lanbeam.local")
        .map_err(|e| LanBeamError::PeerUnreachable(format!("{target}: {e}")))?
        .await
        .map_err(|e| LanBeamError::PeerUnreachable(format!("{target}: {e}")))?;

    Ok((endpoint, conn))
}
