mod cli;
mod crypto;
mod discovery;
mod error;
mod manifest;
mod transfer;
mod transport;
mod web;
mod win_sys;

use std::io::{self, Write};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use indicatif::{ProgressBar, ProgressStyle};
use tokio::sync::{RwLock, broadcast};

use crate::cli::{Cli, Commands};
use crate::crypto::{NodeIdentity, generate_pin};
use crate::discovery::{PeerRegistry, list_active_ipv4_nics, local_hostname, spawn_discovery};
use crate::manifest::{ConflictPolicy, build_manifest};
use crate::transfer::{
    ReceiveOutcome, ReceiverStripeConfig, SessionRegistry, StripeTarget, TransferProgress,
    receive_connection_with_sessions, send_batch_striped, send_benchmark_striped,
};
use crate::transport::{
    ALPN_BENCH, ALPN_BENCH_V2, CongestionMode, connect_with_alpn_and_options_fallback,
    connect_with_options_fallback, infer_local_bind_ip, negotiated_v2, negotiated_v3,
    negotiated_v4, negotiated_v5, start_quic_servers,
};
use crate::web::{WebState, bind_web_listener, build_router};
use crate::win_sys::load_saved_out_dir;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    // Support dragging a file/folder directly onto lanbeam.exe in Windows Explorer
    let args: Vec<String> = std::env::args().collect();
    if args.len() >= 2 && !args[1].starts_with('-') {
        let maybe_path = PathBuf::from(&args[1]);
        if maybe_path.exists()
            && !matches!(
                args[1].as_str(),
                "send" | "receive" | "web" | "peers" | "bench" | "help"
            )
        {
            let paths: Vec<PathBuf> = args[1..].iter().map(PathBuf::from).collect();
            return run_send(
                paths,
                None,
                53319,
                None,
                16,
                false,
                CongestionMode::Cubic,
                None,
                false,
                false,
            )
            .await;
        }
    }

    let cli = Cli::parse();
    match cli.command {
        Some(Commands::Send {
            paths,
            to,
            port,
            pin,
            streams,
            no_compress,
            cc,
            conns,
            skip_identical,
            no_gso,
        }) => run_send(paths, to, port, pin, streams, no_compress, cc, conns, skip_identical, no_gso).await,
        Some(Commands::Receive {
            out,
            port,
            pin,
            conflict,
            cc,
        }) => run_receive(out, port, pin, conflict.into(), cc).await,
        Some(Commands::Web {
            port,
            quic_port,
            out,
            pin,
            no_open,
            cc,
        }) => run_web(port, quic_port, out, pin, !no_open, cc).await,
        Some(Commands::Peers { timeout_secs }) => run_peers(timeout_secs).await,
        Some(Commands::Bench {
            to,
            port,
            mb,
            pin,
            streams,
            cc,
            conns,
            no_gso,
        }) => run_bench(to, port, mb, pin, streams, cc, conns, no_gso).await,
        None => {
            // Double-click single-instance guard: if primary LANBeam Web UI is already serving on
            // 127.0.0.1:8080, focus/open a browser tab to it and exit instead of spawning duplicate ports.
            if is_lanbeam_web_running(8080).await {
                let _ = open::that("http://127.0.0.1:8080");
                println!("LANBeam is already running at http://127.0.0.1:8080 — opened existing session.");
                return Ok(());
            }
            // Double-click friendly default: start Web UI + QUIC receiver and open browser
            run_web(8080, 53319, None, None, true, CongestionMode::Cubic).await
        }
    }
}

async fn is_lanbeam_web_running(port: u16) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(Duration::from_millis(350), async {
        let Ok(mut stream) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await else {
            return false;
        };
        let req = format!(
            "GET /api/info HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
        );
        if stream.write_all(req.as_bytes()).await.is_err() {
            return false;
        }
        let mut buf = Vec::with_capacity(2048);
        if (&mut stream).take(4096).read_to_end(&mut buf).await.is_err() {
            return false;
        }
        let resp = String::from_utf8_lossy(&buf);
        resp.contains("200 OK") && resp.contains("\"quic_port\"")
    })
    .await
    .unwrap_or(false)
}

#[allow(clippy::too_many_arguments)]
async fn run_send(
    paths: Vec<PathBuf>,
    to: Option<String>,
    port: u16,
    pin: Option<String>,
    streams: usize,
    no_compress: bool,
    cc: CongestionMode,
    conns: Option<usize>,
    skip_identical: bool,
    no_gso: bool,
) -> anyhow::Result<()> {
    let manifest = build_manifest(&paths)?;
    let total_files = manifest.large_files.len() + manifest.small_files.len();
    println!(
        "Prepared {} file(s) ({:.2} MB). Scanning LAN for peers...",
        total_files,
        manifest.total_bytes as f64 / (1024.0 * 1024.0)
    );
    if manifest.skipped_symlinks > 0 {
        println!("Note: skipped {} symlink(s) for safety.", manifest.skipped_symlinks);
    }

    let identity = NodeIdentity::generate()?;
    let peer_id = identity.fingerprint_hex()[..12].to_string();
    let registry = PeerRegistry::new();
    spawn_discovery(peer_id, 0, 0, identity.fingerprint_hex(), registry.clone());

    let local_nics = list_active_ipv4_nics();
    let (routes, target_port, expected_fp) = if let Some(ref target) = to {
        if let Ok(ip) = target.parse::<Ipv4Addr>() {
            (vec![(ip, infer_local_bind_ip(ip))], port, None)
        } else {
            let peer = wait_for_peer(&registry, target, Duration::from_secs(6)).await?;
            let routes = peer.candidate_routes(&local_nics);
            if routes.is_empty() {
                anyhow::bail!("No reachable IP for peer {}", peer.hostname);
            }
            (routes, peer.quic_port, peer.fingerprint_bytes())
        }
    } else {
        let peers_all = wait_for_any_peers(&registry, Duration::from_secs(3)).await;
        let my_host = local_hostname();
        let external: Vec<_> = peers_all
            .iter()
            .filter(|p| !p.is_self_host(&my_host, &local_nics))
            .cloned()
            .collect();
        let peers = if !external.is_empty() { external } else { peers_all };
        if peers.is_empty() {
            anyhow::bail!(
                "No LANBeam peers discovered. Run `lanbeam receive` on the target PC or pass `--to <IP>`."
            );
        }
        let chosen = if peers.len() == 1 {
            peers.into_iter().next().unwrap()
        } else {
            println!("Discovered peers:");
            for (idx, p) in peers.iter().enumerate() {
                let tag = if p.has_direct_ethernet { "Direct Ethernet" } else { "LAN" };
                println!("  [{}] {} ({tag})", idx + 1, p.hostname);
            }
            print!("Select peer [1-{}]: ", peers.len());
            io::stdout().flush()?;
            let mut line = String::new();
            io::stdin().read_line(&mut line)?;
            let idx: usize = line.trim().parse::<usize>().unwrap_or(1).saturating_sub(1);
            peers.into_iter().nth(idx).ok_or_else(|| anyhow::anyhow!("Invalid selection"))?
        };
        let routes = chosen.candidate_routes(&local_nics);
        if routes.is_empty() {
            anyhow::bail!("No reachable IP for peer");
        }
        (routes, chosen.quic_port, chosen.fingerprint_bytes())
    };

    let pin_str = match pin {
        Some(p) => p,
        None => {
            print!("Enter pairing PIN shown on receiver: ");
            io::stdout().flush()?;
            let mut line = String::new();
            io::stdin().read_line(&mut line)?;
            line.trim().to_string()
        }
    };

    let effective_conns = conns
        .unwrap_or(if manifest.total_bytes >= 64 * 1024 * 1024 { 6 } else { 1 })
        .clamp(1, 8);

    println!("Connecting to {}:{} via QUIC...", routes[0].0, target_port);
    let first_attempt = execute_cli_send_attempt(
        &routes,
        target_port,
        expected_fp,
        cc,
        effective_conns,
        no_gso,
        skip_identical,
        &manifest,
        &pin_str,
        streams,
        !no_compress,
    )
    .await;

    let (chosen_ip, proto_label, secs) = match first_attempt {
        Ok(ok) => ok,
        Err(err) => {
            if !no_gso && err.is_transient_quic_drop() {
                eprintln!(
                    "Primary QUIC attempt dropped ({err}); retrying in Safe UDP mode (no GSO/USO, 1200 MTU, 1 conn)..."
                );
                let mut rotated_routes = routes.clone();
                if rotated_routes.len() > 1 {
                    rotated_routes.rotate_left(1);
                }
                execute_cli_send_attempt(
                    &rotated_routes,
                    target_port,
                    expected_fp,
                    cc,
                    1,
                    true,
                    skip_identical,
                    &manifest,
                    &pin_str,
                    streams,
                    !no_compress,
                )
                .await?
            } else {
                return Err(err.into());
            }
        }
    };

    let mbps = (manifest.total_bytes as f64 / (1024.0 * 1024.0)) / secs;
    let gbps = (manifest.total_bytes as f64 * 8.0 / 1_000_000_000.0) / secs;
    println!(
        "Summary: {:.2} MB in {:.3}s | {:.1} MB/s ({:.2} Gbps) via {} ({})",
        manifest.total_bytes as f64 / (1024.0 * 1024.0),
        secs,
        mbps,
        gbps,
        chosen_ip,
        proto_label
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn execute_cli_send_attempt(
    routes: &[(Ipv4Addr, Option<Ipv4Addr>)],
    target_port: u16,
    expected_fp: Option<[u8; 32]>,
    cc: CongestionMode,
    effective_conns: usize,
    safe_udp: bool,
    skip_identical: bool,
    manifest: &crate::manifest::TransferManifest,
    pin_str: &str,
    streams: usize,
    compress: bool,
) -> crate::error::Result<(Ipv4Addr, String, f64)> {
    let (chosen_ip, ep, conn) =
        connect_with_options_fallback(routes, target_port, expected_fp, cc, safe_udp).await?;
    if chosen_ip != routes[0].0 {
        println!("Connected via fallback route {chosen_ip}:{target_port}");
    }

    let (ptx, mut prx) = broadcast::channel::<TransferProgress>(128);
    let pb = ProgressBar::new(manifest.total_bytes);
    pb.set_style(
        ProgressStyle::default_bar()
            .template("[{elapsed_precise}] [{bar:40.cyan/blue}] {bytes}/{total_bytes} ({bytes_per_sec}, ETA {eta})")
            .unwrap()
            .progress_chars("=>-"),
    );

    let pb_clone = pb.clone();
    let prog_task = tokio::spawn(async move {
        while let Ok(p) = prx.recv().await {
            pb_clone.set_position(p.bytes_done);
            if p.finished {
                break;
            }
        }
    });

    let local_bind_ip = routes.iter().find(|r| r.0 == chosen_ip).and_then(|r| r.1);
    let transfer_start = Instant::now();
    let proto_label = if negotiated_v5(&conn) {
        if effective_conns > 1 {
            format!("lanbeam/5 ({effective_conns} conns)")
        } else {
            "lanbeam/5".to_string()
        }
    } else if negotiated_v4(&conn) {
        if effective_conns > 1 {
            format!("lanbeam/4 ({effective_conns} conns)")
        } else {
            "lanbeam/4".to_string()
        }
    } else if negotiated_v3(&conn) {
        if effective_conns > 1 {
            format!("lanbeam/3 ({effective_conns} conns)")
        } else {
            "lanbeam/3".to_string()
        }
    } else if negotiated_v2(&conn) {
        "lanbeam/2".to_string()
    } else {
        "lanbeam/1".to_string()
    };
    let res = send_batch_striped(
        &conn,
        Some(StripeTarget {
            peer_ip: chosen_ip,
            local_bind_ip,
            primary_port: target_port,
            expected_fp,
            cc,
            conns: effective_conns,
            skip_identical,
            safe_udp,
        }),
        manifest,
        pin_str,
        streams,
        compress,
        Some(ptx),
    )
    .await;
    ep.wait_idle().await;
    let _ = prog_task.await;
    res?;
    pb.finish_with_message("Transfer complete!");
    Ok((
        chosen_ip,
        if safe_udp {
            format!("{proto_label}, Safe UDP")
        } else {
            proto_label
        },
        transfer_start.elapsed().as_secs_f64().max(0.001),
    ))
}

#[allow(clippy::too_many_arguments)]
async fn run_bench(
    to: Option<String>,
    port: u16,
    mb: u64,
    pin: Option<String>,
    streams: usize,
    cc: CongestionMode,
    conns: usize,
    no_gso: bool,
) -> anyhow::Result<()> {
    let identity = NodeIdentity::generate()?;
    let peer_id = identity.fingerprint_hex()[..12].to_string();
    let registry = PeerRegistry::new();
    spawn_discovery(peer_id, 0, 0, identity.fingerprint_hex(), registry.clone());

    let local_nics = list_active_ipv4_nics();
    let (routes, target_port, expected_fp) = if let Some(ref target) = to {
        if let Ok(ip) = target.parse::<Ipv4Addr>() {
            (vec![(ip, infer_local_bind_ip(ip))], port, None)
        } else {
            let peer = wait_for_peer(&registry, target, Duration::from_secs(6)).await?;
            let routes = peer.candidate_routes(&local_nics);
            if routes.is_empty() {
                anyhow::bail!("No reachable IP for peer {}", peer.hostname);
            }
            (routes, peer.quic_port, peer.fingerprint_bytes())
        }
    } else {
        let peers_all = wait_for_any_peers(&registry, Duration::from_secs(3)).await;
        let my_host = local_hostname();
        let peers: Vec<_> = peers_all
            .into_iter()
            .filter(|p| !p.is_self_host(&my_host, &local_nics))
            .collect();
        if peers.is_empty() {
            anyhow::bail!("No external LANBeam peers discovered. Pass `--to <IP>`.");
        }
        let chosen = peers.into_iter().next().unwrap();
        let routes = chosen.candidate_routes(&local_nics);
        (routes, chosen.quic_port, chosen.fingerprint_bytes())
    };

    let pin_str = match pin {
        Some(p) => p,
        None => {
            print!("Enter pairing PIN shown on receiver: ");
            io::stdout().flush()?;
            let mut line = String::new();
            io::stdin().read_line(&mut line)?;
            line.trim().to_string()
        }
    };

    println!(
        "Benchmarking {}:{} ({mb} MiB synthetic, {streams} streams, {} conn(s))...",
        routes[0].0,
        target_port,
        conns.clamp(1, 8)
    );
    let (chosen_ip, ep, conn) = connect_with_alpn_and_options_fallback(
        &routes,
        target_port,
        expected_fp,
        cc,
        vec![ALPN_BENCH_V2.to_vec(), ALPN_BENCH.to_vec()],
        no_gso,
    )
    .await?;
    let local_bind_ip = routes.iter().find(|r| r.0 == chosen_ip).and_then(|r| r.1);

    let total_bytes = mb.max(1) * 1024 * 1024;
    let (ptx, mut prx) = broadcast::channel::<TransferProgress>(128);
    let pb = ProgressBar::new(total_bytes);
    pb.set_style(
        ProgressStyle::default_bar()
            .template("[{elapsed_precise}] [{bar:40.magenta/blue}] {bytes}/{total_bytes} ({bytes_per_sec})")
            .unwrap()
            .progress_chars("=>-"),
    );
    let pb_c = pb.clone();
    let prog_task = tokio::spawn(async move {
        while let Ok(p) = prx.recv().await {
            pb_c.set_position(p.bytes_done);
            if p.finished {
                break;
            }
        }
    });

    let (sent, elapsed) = send_benchmark_striped(
        &conn,
        Some(StripeTarget {
            peer_ip: chosen_ip,
            local_bind_ip,
            primary_port: target_port,
            expected_fp,
            cc,
            conns: conns.clamp(1, 8),
            skip_identical: false,
            safe_udp: no_gso,
        }),
        mb,
        streams,
        &pin_str,
        Some(ptx),
    )
    .await?;
    ep.wait_idle().await;
    prog_task.abort();
    pb.finish_and_clear();
    let secs = elapsed.as_secs_f64().max(0.001);
    let mbps = (sent as f64 / (1024.0 * 1024.0)) / secs;
    let gbps = (sent as f64 * 8.0 / 1_000_000_000.0) / secs;
    println!(
        "Benchmark Result ({chosen_ip}:{target_port}): {mb} MiB in {:.3}s -> {:.1} MB/s ({:.2} Gbps)",
        secs, mbps, gbps
    );
    Ok(())
}

async fn run_receive(
    out: PathBuf,
    port: u16,
    pin: Option<String>,
    conflict: ConflictPolicy,
    cc: CongestionMode,
) -> anyhow::Result<()> {
    std::fs::create_dir_all(&out)?;
    let identity = Arc::new(NodeIdentity::generate()?);
    let peer_id = identity.fingerprint_hex()[..12].to_string();
    let (quic_port, mut conn_rx) = start_quic_servers(&identity, port, cc)?;
    let pin_str = pin.unwrap_or_else(generate_pin);
    let sessions = SessionRegistry::new();
    let stripe_cfg = ReceiverStripeConfig {
        identity: identity.clone(),
        cc,
    };

    let registry = PeerRegistry::new();
    spawn_discovery(
        peer_id,
        quic_port,
        0,
        identity.fingerprint_hex(),
        registry,
    );

    println!("LANBeam Receiver ready on QUIC port {quic_port}");
    println!("Pairing PIN: {pin_str}");
    println!("Saving to:   {}", out.display());
    print_local_nics(None);
    println!("Waiting for incoming transfer (Ctrl+C to stop)...");

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("\nShutting down cleanly.");
                break;
            }
            Some(conn) = conn_rx.recv() => {
                let remote = conn.remote_address();
                let out_c = out.clone();
                let pin_c = pin_str.clone();
                let sess_c = sessions.clone();
                let scfg_c = stripe_cfg.clone();
                tokio::spawn(async move {
                    let (ptx, mut prx) = broadcast::channel::<TransferProgress>(128);
                    let prog_task = tokio::spawn(async move {
                        let mut pb: Option<ProgressBar> = None;
                        while let Ok(p) = prx.recv().await {
                            let bar = pb.get_or_insert_with(|| {
                                let b = ProgressBar::new(p.total_bytes);
                                b.set_style(
                                    ProgressStyle::default_bar()
                                        .template("[{elapsed_precise}] [{bar:40.green/black}] {bytes}/{total_bytes} ({bytes_per_sec})")
                                        .unwrap()
                                        .progress_chars("=>-"),
                                );
                                b
                            });
                            bar.set_position(p.bytes_done);
                            if p.finished {
                                bar.finish_with_message("Received!");
                                break;
                            }
                        }
                    });
                    match receive_connection_with_sessions(
                        conn,
                        &out_c,
                        &pin_c,
                        conflict,
                        Some(ptx),
                        sess_c,
                        Some(scfg_c),
                    )
                    .await
                    {
                        Ok(ReceiveOutcome::Completed(m)) => {
                            let _ = prog_task.await;
                            println!("Incoming from {remote}: completed {} file(s) into {}", m.large_files.len() + m.small_files.len(), out_c.display());
                        }
                        Ok(ReceiveOutcome::JoinedWorker) => {
                            let _ = prog_task.await;
                        }
                        Err(e) => {
                            let _ = prog_task.await;
                            eprintln!("Transfer from {remote} failed: {e}");
                        }
                    }
                });
            }
        }
    }
    Ok(())
}

async fn run_web(
    preferred_web_port: u16,
    preferred_quic_port: u16,
    out: Option<PathBuf>,
    pin: Option<String>,
    open_browser: bool,
    cc: CongestionMode,
) -> anyhow::Result<()> {
    let persist_out_dir = out.is_none();
    let initial_out = out
        .or_else(load_saved_out_dir)
        .unwrap_or_else(|| PathBuf::from("./lanbeam-received"));
    std::fs::create_dir_all(&initial_out)?;
    let identity = Arc::new(NodeIdentity::generate()?);
    let peer_id = identity.fingerprint_hex()[..12].to_string();
    let (quic_port, mut conn_rx) = start_quic_servers(&identity, preferred_quic_port, cc)?;
    let (listener, web_port) = bind_web_listener(preferred_web_port).await?;
    let pin_str = pin.unwrap_or_else(generate_pin);
    let sessions = SessionRegistry::new();
    let stripe_cfg = ReceiverStripeConfig {
        identity: identity.clone(),
        cc,
    };

    let registry = PeerRegistry::new();
    spawn_discovery(
        peer_id,
        quic_port,
        web_port,
        identity.fingerprint_hex(),
        registry.clone(),
    );

    let (progress_tx, _) = broadcast::channel::<TransferProgress>(128);
    let shared_out = Arc::new(RwLock::new(initial_out.clone()));
    let state = WebState {
        out_dir: shared_out.clone(),
        persist_out_dir,
        web_port,
        quic_port,
        pin: pin_str.clone(),
        registry,
        progress_tx: progress_tx.clone(),
        snippets: Arc::new(RwLock::new(Vec::new())),
    };

    println!("==========================================");
    println!("  LANBeam Ready (Zero-Install Web + QUIC)");
    println!("==========================================");
    println!("  Web UI:      http://127.0.0.1:{web_port}");
    println!("  QUIC Port:   {quic_port}");
    println!("  Pairing PIN: {pin_str}");
    println!("  Output Dir:  {}", initial_out.display());
    print_local_nics(Some(web_port));
    println!("  Press Ctrl+C to stop.");

    if open_browser {
        let url = format!("http://127.0.0.1:{web_port}");
        let _ = open::that(url);
    }

    let out_clone = shared_out.clone();
    let pin_clone = pin_str.clone();
    let sess_clone = sessions.clone();
    tokio::spawn(async move {
        while let Some(conn) = conn_rx.recv().await {
            let out_lock = out_clone.clone();
            let p = pin_clone.clone();
            let ptx = progress_tx.clone();
            let s = sess_clone.clone();
            let scfg = stripe_cfg.clone();
            tokio::spawn(async move {
                let o = out_lock.read().await.clone();
                if let Err(e) = receive_connection_with_sessions(
                    conn,
                    &o,
                    &p,
                    ConflictPolicy::Rename,
                    Some(ptx),
                    s,
                    Some(scfg),
                )
                .await
                {
                    eprintln!("QUIC receive error: {e}");
                }
            });
        }
    });

    let app = build_router(state);
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await?;
    Ok(())
}

async fn run_peers(timeout_secs: u64) -> anyhow::Result<()> {
    let identity = NodeIdentity::generate()?;
    let peer_id = identity.fingerprint_hex()[..12].to_string();
    let registry = PeerRegistry::new();
    spawn_discovery(peer_id, 0, 0, identity.fingerprint_hex(), registry.clone());

    println!("Local Network Interfaces:");
    print_local_nics(None);
    println!("\nScanning for LANBeam peers ({timeout_secs}s)...");
    tokio::time::sleep(Duration::from_secs(timeout_secs)).await;

    let peers = registry.list_active().await;
    if peers.is_empty() {
        println!("No peers discovered.");
    } else {
        for p in peers {
            let tag = if p.has_direct_ethernet { "Direct Ethernet (169.254.x.x)" } else { "LAN" };
            println!(
                "  - {} [{}] | IPs: {:?} | Direct: {:?} | QUIC: {} | Web: {}",
                p.hostname, tag, p.ips, p.link_local_ips, p.quic_port, p.web_port
            );
        }
    }
    Ok(())
}

async fn wait_for_any_peers(
    registry: &PeerRegistry,
    timeout: Duration,
) -> Vec<crate::discovery::DiscoveredPeer> {
    let start = tokio::time::Instant::now();
    let min_wait = Duration::from_millis(2200);
    loop {
        let peers = registry.list_active().await;
        if peers.iter().any(|p| p.has_direct_ethernet && p.quic_port > 0) {
            return peers;
        }
        let elapsed = start.elapsed();
        if elapsed >= timeout || (elapsed >= min_wait && !peers.is_empty()) {
            return peers;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn wait_for_peer(
    registry: &PeerRegistry,
    query: &str,
    timeout: Duration,
) -> anyhow::Result<crate::discovery::DiscoveredPeer> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(p) = registry.find_by_query(query).await {
            return Ok(p);
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!("Timed out waiting for peer '{query}'");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn print_local_nics(web_port: Option<u16>) {
    let nics = list_active_ipv4_nics();
    if nics.is_empty() {
        println!("  (No active non-loopback IPv4 interfaces detected)");
        return;
    }
    for nic in nics {
        let kind = if nic.is_link_local { "Direct Ethernet 169.254" } else { "LAN" };
        if let Some(wp) = web_port {
            println!("  [{kind}] {}: http://{}:{wp}", nic.name, nic.ip);
        } else {
            println!("  [{kind}] {}: {}", nic.name, nic.ip);
        }
    }
}
