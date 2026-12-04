use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, UNIX_EPOCH};

use bytes::Bytes;
use quinn::{Connection, Endpoint, RecvStream, SendStream};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, Semaphore, broadcast};
use tokio::task::JoinSet;

use crate::crypto::{NodeIdentity, PakeReceiver, PakeSender};
use crate::error::{LanBeamError, Result};
use crate::manifest::{
    ConflictPolicy, FileMeta, MICRO_BUNDLE_MAX_FILES, MICRO_BUNDLE_TARGET_BYTES, TransferManifest,
    adaptive_lz4_compress, sanitize_rel_path,
};
use crate::transport::{
    ALPN_BENCH_V2, ALPN_V3, ALPN_V4, ALPN_V5, CongestionMode, ExtraQuicEndpoints,
    bind_extra_quic_endpoints, connect_to_peer_with_options, map_quinn_connection_error,
    negotiated_bench, negotiated_bench_v2, negotiated_v2, negotiated_v3, negotiated_v4,
    negotiated_v5,
};
use crate::win_sys::{
    TransferPowerAndTimerGuard, apply_mtime_on_handle, check_disk_limits, open_sequential_read,
    preallocate_file_clusters, rename_with_retry, to_extended_path,
};

type PreparedChunk = (Vec<u8>, [u8; 32], Option<Vec<u8>>);

const LANE_LARGE_CHUNK: u8 = 1;
const LANE_MICRO_BUNDLE: u8 = 2;
const FRAME_EOF: u8 = 0xFF;
const MAGIC_JOIN: u8 = 0xFE;
const RAYON_BLAKE3_THRESHOLD: usize = 2 * 1024 * 1024;
const SEQ_REORDER_MAX_BUFFERED: usize = 16;
const V2_INFLIGHT_PER_STREAM: usize = 4;
const LZ4_CIRCUIT_BREAKER_LIMIT: u8 = 3;
const STATE_FLUSH_INTERVAL: Duration = Duration::from_secs(2);
const STATE_FLUSH_CHUNKS: u32 = 32;
const MAX_CHUNK_WIRE_LEN: usize = 16 * 1024 * 1024;
const MAX_BUNDLE_WIRE_LEN: usize = 16 * 1024 * 1024;

/// Computes BLAKE3 checksum. Uses single-core SIMD when parallel QUIC workers already saturate cores,
/// avoiding nested Rayon cache/thread-pool contention; enables Rayon tree hashing when alone.
#[inline]
fn fast_blake3_ctx(data: &[u8], allow_rayon: bool) -> [u8; 32] {
    if allow_rayon && data.len() >= RAYON_BLAKE3_THRESHOLD {
        let mut hasher = blake3::Hasher::new();
        hasher.update_rayon(data);
        *hasher.finalize().as_bytes()
    } else {
        *blake3::hash(data).as_bytes()
    }
}

#[inline]
fn fast_blake3(data: &[u8]) -> [u8; 32] {
    fast_blake3_ctx(data, false)
}

/// Parameters for dialing secondary QUIC striping connections (`lanbeam/5`, `lanbeam/4`, `lanbeam/3`, or `lanbeam/bench-v2`).
#[derive(Clone, Debug)]
pub struct StripeTarget {
    pub peer_ip: Ipv4Addr,
    pub local_bind_ip: Option<Ipv4Addr>,
    pub primary_port: u16,
    pub expected_fp: Option<[u8; 32]>,
    pub cc: CongestionMode,
    pub conns: usize,
    pub skip_identical: bool,
    pub safe_udp: bool,
}

/// Optional configuration allowing the receiver to bind ephemeral extra UDP sockets for `lanbeam/3`.
#[derive(Clone)]
pub struct ReceiverStripeConfig {
    pub identity: Arc<NodeIdentity>,
    pub cc: CongestionMode,
}

/// Outcome reported by [`receive_connection_with_sessions`].
#[derive(Debug)]
pub enum ReceiveOutcome {
    Completed(TransferManifest),
    JoinedWorker,
}

/// Shared registry routing secondary QUIC striping connections to active primary transfer sessions.
#[derive(Default)]
pub struct SessionRegistry {
    active: std::sync::Mutex<HashMap<[u8; 16], tokio::sync::mpsc::Sender<Connection>>>,
}

impl SessionRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn register(
        self: &Arc<Self>,
    ) -> (
        [u8; 16],
        tokio::sync::mpsc::Receiver<Connection>,
        SessionGuard,
    ) {
        let mut token = [0u8; 16];
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut token);
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        self.active.lock().unwrap().insert(token, tx);
        (
            token,
            rx,
            SessionGuard {
                registry: Arc::clone(self),
                token,
            },
        )
    }

    fn get(&self, token: &[u8; 16]) -> Option<tokio::sync::mpsc::Sender<Connection>> {
        self.active.lock().unwrap().get(token).cloned()
    }
}

struct SessionGuard {
    registry: Arc<SessionRegistry>,
    token: [u8; 16],
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.registry.active.lock().unwrap().remove(&self.token);
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct SessionStripeInfo {
    session_token: [u8; 16],
    extra_ports: Vec<u16>,
}

/// Live progress update emitted for CLI bars and Web UI WebSockets.
#[derive(Debug, Clone, Serialize)]
pub struct TransferProgress {
    pub direction: String,
    pub bytes_done: u64,
    pub total_bytes: u64,
    pub speed_mbps: f64,
    pub current_file: String,
    pub finished: bool,
    pub error: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ReceiverAcceptance {
    accepted: bool,
    /// Map of `file_id -> set of already-verified chunk indices` on disk.
    completed_chunks: HashMap<u32, HashSet<u32>>,
    /// Files skipped due to `ConflictPolicy::Skip`.
    skip_files: HashSet<u32>,
    /// Resolved final relative paths.
    resolved_paths: HashMap<u32, String>,
}

/// Compact binary bitfield for `.lanbeam.state` (8x-64x smaller than JSON `HashSet<u32>`).
#[derive(Debug, Serialize, Deserialize)]
struct ResumeBitfield {
    file_size: u64,
    chunk_size: u32,
    total_chunks: u32,
    mtime_secs: i64,
    bits: Vec<u8>,
}

impl ResumeBitfield {
    fn new(file_size: u64, chunk_size: u32, total_chunks: u32, mtime_secs: i64) -> Self {
        let byte_len = (total_chunks as usize).div_ceil(8);
        Self {
            file_size,
            chunk_size,
            total_chunks,
            mtime_secs,
            bits: vec![0u8; byte_len],
        }
    }

    fn mark(&mut self, idx: u32) {
        let byte_i = (idx / 8) as usize;
        let bit_i = idx % 8;
        if let Some(b) = self.bits.get_mut(byte_i) {
            *b |= 1 << bit_i;
        }
    }

    fn contains(&self, idx: u32) -> bool {
        let byte_i = (idx / 8) as usize;
        let bit_i = idx % 8;
        self.bits
            .get(byte_i)
            .is_some_and(|&b| (b & (1 << bit_i)) != 0)
    }

    fn to_hash_set(&self) -> HashSet<u32> {
        let mut set = HashSet::new();
        for idx in 0..self.total_chunks {
            if self.contains(idx) {
                set.insert(idx);
            }
        }
        set
    }
}

/// Pool of independent `File` handles for a single `.lanbeam.part` file.
/// Avoids per-chunk `CreateFileW`/`CloseHandle` syscalls while keeping zero shared-cursor races.
struct FileHandlePool {
    path: PathBuf,
    handles: std::sync::Mutex<Vec<File>>,
}

impl FileHandlePool {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            handles: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn acquire(&self) -> std::io::Result<File> {
        if let Some(f) = self.handles.lock().unwrap().pop() {
            return Ok(f);
        }
        OpenOptions::new()
            .write(true)
            .open(to_extended_path(&self.path))
    }

    fn release(&self, f: File) {
        let mut guard = self.handles.lock().unwrap();
        if guard.len() < 16 {
            guard.push(f);
        }
    }

    fn write_at(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
        let file = self.acquire()?;
        let res = write_handle_at_offset(&file, offset, data);
        if res.is_ok() {
            self.release(file);
        }
        res
    }
}

/// Reusable buffer pool eliminating repeated `VirtualAlloc`/page-fault churn on 2–4 MiB chunks.
struct BufferPool {
    buffers: std::sync::Mutex<Vec<Vec<u8>>>,
}

impl BufferPool {
    fn new() -> Self {
        Self {
            buffers: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn acquire(&self, len: usize) -> Vec<u8> {
        if let Some(mut buf) = self.buffers.lock().unwrap().pop() {
            if buf.len() < len {
                buf.resize(len, 0);
            }
            return buf;
        }
        vec![0u8; len]
    }

    fn release(&self, buf: Vec<u8>) {
        if buf.is_empty() {
            return;
        }
        let mut guard = self.buffers.lock().unwrap();
        if guard.len() < 32 {
            guard.push(buf);
        }
    }
}

/// Zero-copy `Bytes` owner that automatically returns the backing buffer to [`BufferPool`] on drop.
struct PooledChunkBuf {
    buf: Vec<u8>,
    len: usize,
    pool: Arc<BufferPool>,
}

impl AsRef<[u8]> for PooledChunkBuf {
    fn as_ref(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl Drop for PooledChunkBuf {
    fn drop(&mut self) {
        let b = std::mem::take(&mut self.buf);
        self.pool.release(b);
    }
}

/// Pool of sequential-read `File` handles per source file on the sender.
/// Avoids per-chunk `CreateFileW`/`CloseHandle` syscalls while remaining thread-safe.
struct ReadHandlePool {
    path: PathBuf,
    handles: std::sync::Mutex<Vec<File>>,
}

impl ReadHandlePool {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            handles: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn read_at(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
        let mut file = match self.handles.lock().unwrap().pop() {
            Some(f) => f,
            None => open_sequential_read(&self.path)?,
        };
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(buf)?;
        let mut guard = self.handles.lock().unwrap();
        if guard.len() < 16 {
            guard.push(file);
        }
        Ok(())
    }
}

fn map_conn_err(stage: &str, e: quinn::ConnectionError) -> LanBeamError {
    map_quinn_connection_error(stage, &e)
}

fn map_write_err(stage: &str, e: quinn::WriteError) -> LanBeamError {
    match e {
        quinn::WriteError::ConnectionLost(ce) => map_quinn_connection_error(stage, &ce),
        other => LanBeamError::Protocol(format!("{stage}: {other}")),
    }
}

fn map_read_exact_err(stage: &str, e: quinn::ReadExactError) -> LanBeamError {
    match e {
        quinn::ReadExactError::ReadError(quinn::ReadError::ConnectionLost(ce)) => {
            map_quinn_connection_error(stage, &ce)
        }
        other => LanBeamError::Protocol(format!("{stage}: {other}")),
    }
}

async fn write_framed<T: Serialize>(send: &mut SendStream, msg: &T) -> Result<()> {
    write_framed_stage("control stream write", send, msg).await
}

async fn write_framed_stage<T: Serialize>(
    stage: &str,
    send: &mut SendStream,
    msg: &T,
) -> Result<()> {
    let bytes = bincode::serialize(msg)
        .map_err(|e| LanBeamError::Protocol(format!("{stage} serialize failed: {e}")))?;
    let len = u32::try_from(bytes.len())
        .map_err(|_| LanBeamError::Protocol(format!("{stage}: framed message too large")))?;
    send.write_all(&len.to_be_bytes())
        .await
        .map_err(|e| map_write_err(stage, e))?;
    send.write_all(&bytes)
        .await
        .map_err(|e| map_write_err(stage, e))?;
    Ok(())
}

async fn read_framed<T: for<'de> Deserialize<'de>>(
    recv: &mut RecvStream,
    max_bytes: usize,
) -> Result<T> {
    read_framed_stage("control stream read", recv, max_bytes).await
}

async fn read_framed_stage<T: for<'de> Deserialize<'de>>(
    stage: &str,
    recv: &mut RecvStream,
    max_bytes: usize,
) -> Result<T> {
    let mut first = [0u8; 1];
    recv.read_exact(&mut first)
        .await
        .map_err(|e| map_read_exact_err(stage, e))?;
    read_framed_with_first_byte_stage(stage, recv, first[0], max_bytes).await
}

async fn read_framed_with_first_byte_stage<T: for<'de> Deserialize<'de>>(
    stage: &str,
    recv: &mut RecvStream,
    first_byte: u8,
    max_bytes: usize,
) -> Result<T> {
    let mut rest3 = [0u8; 3];
    recv.read_exact(&mut rest3)
        .await
        .map_err(|e| map_read_exact_err(stage, e))?;
    let len = u32::from_be_bytes([first_byte, rest3[0], rest3[1], rest3[2]]) as usize;
    if len > max_bytes {
        return Err(LanBeamError::Protocol(format!(
            "{stage}: framed message {len} exceeds limit {max_bytes}"
        )));
    }
    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf)
        .await
        .map_err(|e| map_read_exact_err(stage, e))?;
    bincode::deserialize(&buf)
        .map_err(|e| LanBeamError::Protocol(format!("{stage} deserialize failed: {e}")))
}

async fn connect_secondary_connections(
    stripe: &StripeTarget,
    info: &SessionStripeInfo,
    alpn: Vec<u8>,
) -> (Vec<Endpoint>, Vec<Connection>) {
    let target_extra = stripe.conns.clamp(1, 8).saturating_sub(1);
    if target_extra == 0 {
        return (Vec::new(), Vec::new());
    }
    let mut set = JoinSet::new();
    for idx in 0..target_extra {
        let target = stripe.clone();
        let token = info.session_token;
        let extra_port = info.extra_ports.get(idx).copied();
        let alpn_c = alpn.clone();
        set.spawn(async move {
            let mut joined: Option<(Endpoint, Connection)> = None;
            if let Some(ep_port) = extra_port
                && let Ok(Ok(pair)) = tokio::time::timeout(
                    Duration::from_millis(900),
                    connect_to_peer_with_options(
                        target.peer_ip,
                        ep_port,
                        target.local_bind_ip,
                        target.expected_fp,
                        target.cc,
                        vec![alpn_c.clone()],
                        target.safe_udp,
                    ),
                )
                .await
            {
                joined = Some(pair);
            }
            let (ep, conn) = match joined {
                Some(pair) => pair,
                None => {
                    connect_to_peer_with_options(
                        target.peer_ip,
                        target.primary_port,
                        target.local_bind_ip,
                        target.expected_fp,
                        target.cc,
                        vec![alpn_c],
                        target.safe_udp,
                    )
                    .await
                    .ok()?
                }
            };
            let (mut send, mut recv) = conn.open_bi().await.ok()?;
            let mut join_msg = [0u8; 17];
            join_msg[0] = MAGIC_JOIN;
            join_msg[1..17].copy_from_slice(&token);
            send.write_all(&join_msg).await.ok()?;
            let _ = send.finish();
            let mut ack = [0u8; 1];
            match tokio::time::timeout(Duration::from_secs(2), recv.read_exact(&mut ack)).await {
                Ok(Ok(())) if ack[0] == 1 => Some((ep, conn)),
                _ => {
                    conn.close(0u32.into(), b"join-failed");
                    None
                }
            }
        });
    }

    let mut eps = Vec::with_capacity(target_extra);
    let mut conns = Vec::with_capacity(target_extra);
    while let Some(res) = set.join_next().await {
        if let Ok(Some((ep, conn))) = res {
            eps.push(ep);
            conns.push(conn);
        }
    }
    (eps, conns)
}

struct StripeSessionReceiver {
    stripe_info: SessionStripeInfo,
    stream_rx: tokio::sync::mpsc::Receiver<(SendStream, RecvStream)>,
    _session_guard: Option<SessionGuard>,
    _extra_endpoints: Option<ExtraQuicEndpoints>,
    joined_conns: Arc<std::sync::Mutex<Vec<Connection>>>,
    _forwarders: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for StripeSessionReceiver {
    fn drop(&mut self) {
        for h in self._forwarders.drain(..) {
            h.abort();
        }
    }
}

fn spawn_stream_forwarder(
    conn: Connection,
    tx: tokio::sync::mpsc::Sender<(SendStream, RecvStream)>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Ok(pair) = conn.accept_bi().await {
            if tx.send(pair).await.is_err() {
                break;
            }
        }
    })
}

fn setup_stripe_session(
    primary_conn: &Connection,
    register_session: bool,
    extra_port_count: usize,
    sessions: &Arc<SessionRegistry>,
    stripe_cfg: Option<&ReceiverStripeConfig>,
) -> StripeSessionReceiver {
    let (stream_tx, stream_rx) = tokio::sync::mpsc::channel(64);
    let mut forwarders = vec![spawn_stream_forwarder(primary_conn.clone(), stream_tx.clone())];
    let joined_conns = Arc::new(std::sync::Mutex::new(Vec::new()));

    if !register_session {
        return StripeSessionReceiver {
            stripe_info: SessionStripeInfo {
                session_token: [0u8; 16],
                extra_ports: Vec::new(),
            },
            stream_rx,
            _session_guard: None,
            _extra_endpoints: None,
            joined_conns,
            _forwarders: forwarders,
        };
    }

    let (token, mut join_rx, guard) = sessions.register();
    let mut extra_ports = Vec::new();
    let mut extra_endpoints = None;

    if extra_port_count > 0
        && let Some(cfg) = stripe_cfg
    {
        let bind_ip = match primary_conn.local_ip() {
            Some(std::net::IpAddr::V4(ip)) => ip,
            _ => Ipv4Addr::LOCALHOST,
        };
        if let Ok((eps, mut extra_rx)) =
            bind_extra_quic_endpoints(&cfg.identity, bind_ip, extra_port_count, cfg.cc)
        {
            extra_ports = eps.ports.clone();
            extra_endpoints = Some(eps);
            let sessions_c = sessions.clone();
            forwarders.push(tokio::spawn(async move {
                while let Some(extra_conn) = extra_rx.recv().await {
                    let s_c = sessions_c.clone();
                    tokio::spawn(async move {
                        if let Ok((mut s0, mut r0)) = extra_conn.accept_bi().await {
                            let mut hdr = [0u8; 17];
                            if r0.read_exact(&mut hdr).await.is_ok() && hdr[0] == MAGIC_JOIN {
                                let tok: [u8; 16] = hdr[1..17].try_into().unwrap();
                                if let Some(tx) = s_c.get(&tok)
                                    && s0.write_all(&[1u8]).await.is_ok()
                                {
                                    let _ = s0.finish();
                                    let _ = tx.send(extra_conn).await;
                                    return;
                                }
                            }
                            let _ = s0.write_all(&[0u8]).await;
                        }
                    });
                }
            }));
        }
    }

    let stream_tx_join = stream_tx;
    let joined_c = joined_conns.clone();
    forwarders.push(tokio::spawn(async move {
        let mut extra_handles = Vec::new();
        while let Some(extra_conn) = join_rx.recv().await {
            extra_handles.push(spawn_stream_forwarder(
                extra_conn.clone(),
                stream_tx_join.clone(),
            ));
            joined_c.lock().unwrap().push(extra_conn);
        }
        for h in extra_handles {
            h.abort();
        }
    }));

    StripeSessionReceiver {
        stripe_info: SessionStripeInfo {
            session_token: token,
            extra_ports,
        },
        stream_rx,
        _session_guard: Some(guard),
        _extra_endpoints: extra_endpoints,
        joined_conns,
        _forwarders: forwarders,
    }
}

/// Platform-safe offset write on an independent `File` handle.
fn write_handle_at_offset(file: &File, offset: u64, data: &[u8]) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut written = 0;
        while written < data.len() {
            let n = file.seek_write(&data[written..], offset + written as u64)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "seek_write returned 0",
                ));
            }
            written += n;
        }
        Ok(())
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        let mut written = 0;
        while written < data.len() {
            let n = file.write_at(&data[written..], offset + written as u64)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "write_at returned 0",
                ));
            }
            written += n;
        }
        Ok(())
    }
}

/// Sends a prepared `TransferManifest` over an established QUIC `Connection` using SPAKE2 + Dual-Lane streams.
#[cfg_attr(not(test), allow(dead_code))]
pub async fn send_batch(
    conn: &Connection,
    manifest: &TransferManifest,
    pin: &str,
    streams: usize,
    compress: bool,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
) -> Result<()> {
    send_batch_striped(conn, None, manifest, pin, streams, compress, progress_tx).await
}

/// Sends a prepared `TransferManifest`, striping data workers across `stripe.conns` QUIC connections
/// when `lanbeam/3` is negotiated.
pub async fn send_batch_striped(
    conn: &Connection,
    stripe: Option<StripeTarget>,
    manifest: &TransferManifest,
    pin: &str,
    streams: usize,
    compress: bool,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
) -> Result<()> {
    let _guard = TransferPowerAndTimerGuard::acquire();
    let start_time = Instant::now();

    // 1. Control stream: SPAKE2 mutual authentication + Manifest exchange
    let (mut ctrl_send, mut ctrl_recv) = tokio::time::timeout(Duration::from_secs(12), conn.open_bi())
        .await
        .map_err(|_| {
            LanBeamError::TransientTransport(
                "open control stream: timed out waiting for peer QUIC response".into(),
            )
        })?
        .map_err(|e| map_conn_err("open control stream", e))?;

    let is_v5 = negotiated_v5(conn);
    let is_v4 = negotiated_v4(conn);
    let is_v3 = negotiated_v3(conn);
    let is_striped_proto = is_v5 || is_v4 || is_v3;
    let requested_conns: u8 = stripe.as_ref().map_or(1, |t| t.conns.clamp(1, 8) as u8);
    let skip_identical: bool = stripe.as_ref().is_some_and(|t| t.skip_identical);

    let pake = PakeSender::start(pin);
    write_framed_stage("PAKE outbound", &mut ctrl_send, &pake.outbound_msg).await?;
    let peer_pake_msg: Vec<u8> = tokio::time::timeout(
        Duration::from_secs(12),
        read_framed_stage("PAKE response", &mut ctrl_recv, 4096),
    )
    .await
    .map_err(|_| {
        LanBeamError::TransientTransport(
            "PAKE response: timed out (UDP packets may be blocked or dropped by GSO/USO offload)"
                .into(),
        )
    })??;
    let confirm_tag = pake.finish(&peer_pake_msg)?;
    write_framed_stage("PAKE confirm", &mut ctrl_send, &confirm_tag).await?;
    write_framed_stage("manifest write", &mut ctrl_send, manifest).await?;
    if is_v5 {
        write_framed_stage("v5 negotiation", &mut ctrl_send, &(requested_conns, skip_identical)).await?;
    } else if is_v4 {
        write_framed_stage("v4 negotiation", &mut ctrl_send, &requested_conns).await?;
    }

    let acceptance: ReceiverAcceptance = tokio::time::timeout(
        Duration::from_secs(25),
        read_framed_stage("receiver acceptance", &mut ctrl_recv, 16 * 1024 * 1024),
    )
    .await
    .map_err(|_| {
        LanBeamError::TransientTransport(
            "receiver acceptance: timed out sending manifest burst (possible Windows USO/GSO or firewall UDP drop)"
                .into(),
        )
    })??;
    if !acceptance.accepted {
        let reason = match read_framed_stage::<String>("rejection reason", &mut ctrl_recv, 4096).await {
            Ok(msg) if !msg.is_empty() => msg,
            _ => return Err(LanBeamError::Rejected),
        };
        return Err(LanBeamError::Protocol(format!("Receiver rejected: {reason}")));
    }

    let mut conns = vec![conn.clone()];
    let mut extra_endpoints = Vec::new();
    let mut extra_conns = Vec::new();
    if is_striped_proto {
        let stripe_info: SessionStripeInfo = tokio::time::timeout(
            Duration::from_secs(10),
            read_framed_stage("stripe session info", &mut ctrl_recv, 4096),
        )
        .await
        .map_err(|_| {
            LanBeamError::TransientTransport("stripe session info: timed out".into())
        })??;
        if let Some(target) = stripe.as_ref()
            && target.conns > 1
        {
            let alpn = if is_v5 {
                ALPN_V5.to_vec()
            } else if is_v4 {
                ALPN_V4.to_vec()
            } else {
                ALPN_V3.to_vec()
            };
            let (eps, joined) = connect_secondary_connections(target, &stripe_info, alpn).await;
            for c in &joined {
                conns.push(c.clone());
            }
            extra_endpoints = eps;
            extra_conns = joined;
        }
    }

    let bytes_done = Arc::new(AtomicU64::new(0));
    let session_bytes = Arc::new(AtomicU64::new(0));
    let total_bytes = manifest.total_bytes.max(1);

    if is_striped_proto || negotiated_v2(conn) {
        send_batch_v2(
            &conns,
            manifest,
            &acceptance,
            streams,
            compress,
            bytes_done.clone(),
            session_bytes.clone(),
            total_bytes,
            start_time,
            progress_tx.clone(),
        )
        .await?;
    } else {
        send_batch_v1(
            conn,
            manifest,
            &acceptance,
            streams,
            compress,
            bytes_done.clone(),
            session_bytes.clone(),
            total_bytes,
            start_time,
            progress_tx.clone(),
        )
        .await?;
    }

    // Signal completion on control stream and finish send side
    write_framed(&mut ctrl_send, &true).await?;
    let _ = ctrl_send.finish();
    let _: bool = read_framed(&mut ctrl_recv, 64).await?;
    for c in extra_conns {
        c.close(0u32.into(), b"done");
    }
    for ep in extra_endpoints {
        let _ = tokio::time::timeout(Duration::from_millis(500), ep.wait_idle()).await;
    }
    conn.close(0u32.into(), b"done");

    let sdone = session_bytes.load(Ordering::Relaxed);
    emit_progress(
        &progress_tx,
        "send",
        manifest.total_bytes,
        sdone,
        manifest.total_bytes,
        start_time,
        "Complete",
        true,
        None,
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn send_batch_v2(
    conns: &[Connection],
    manifest: &TransferManifest,
    acceptance: &ReceiverAcceptance,
    streams: usize,
    compress: bool,
    bytes_done: Arc<AtomicU64>,
    session_bytes: Arc<AtomicU64>,
    total_bytes: u64,
    start_time: Instant,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
) -> Result<()> {
    let mut large_chunks: Vec<(usize, u32)> = Vec::new();
    let mut read_pools: Vec<Arc<ReadHandlePool>> = Vec::with_capacity(manifest.large_files.len());
    let mut incomp_streaks: Vec<AtomicU8> = Vec::with_capacity(manifest.large_files.len());
    let mut remaining_reads: Vec<AtomicU32> = Vec::with_capacity(manifest.large_files.len());

    for (fidx, file) in manifest.large_files.iter().enumerate() {
        read_pools.push(Arc::new(ReadHandlePool::new(file.source_path.clone())));
        incomp_streaks.push(AtomicU8::new(0));
        if acceptance.skip_files.contains(&file.id) || file.size == 0 {
            remaining_reads.push(AtomicU32::new(0));
            bytes_done.fetch_add(file.size, Ordering::Relaxed);
            continue;
        }
        let done_chunks = acceptance
            .completed_chunks
            .get(&file.id)
            .cloned()
            .unwrap_or_default();
        let mut todo_count = 0u32;
        for chunk_idx in 0..file.total_chunks() {
            if done_chunks.contains(&chunk_idx) {
                let offset = chunk_idx as u64 * file.chunk_size as u64;
                let len = (file.size - offset).min(file.chunk_size as u64);
                bytes_done.fetch_add(len, Ordering::Relaxed);
            } else {
                large_chunks.push((fidx, chunk_idx));
                todo_count += 1;
            }
        }
        remaining_reads.push(AtomicU32::new(todo_count));
    }

    let mut bundles: Vec<Vec<FileMeta>> = Vec::new();
    let mut cur_bundle: Vec<FileMeta> = Vec::new();
    let mut cur_bytes: u64 = 0;
    for file in &manifest.small_files {
        if acceptance.skip_files.contains(&file.id) {
            bytes_done.fetch_add(file.size, Ordering::Relaxed);
            continue;
        }
        cur_bytes += file.size;
        cur_bundle.push(file.clone());
        if cur_bytes >= MICRO_BUNDLE_TARGET_BYTES || cur_bundle.len() >= MICRO_BUNDLE_MAX_FILES {
            bundles.push(std::mem::take(&mut cur_bundle));
            cur_bytes = 0;
        }
    }
    if !cur_bundle.is_empty() {
        bundles.push(cur_bundle);
    }

    let total_work = large_chunks.len() + bundles.len();
    if total_work == 0 {
        return Ok(());
    }

    let num_workers = streams
        .max(conns.len().min(total_work))
        .clamp(1, 16)
        .min(total_work);
    let large_files = Arc::new(manifest.large_files.clone());
    let large_chunks = Arc::new(large_chunks);
    let read_pools = Arc::new(read_pools);
    let incomp_streaks = Arc::new(incomp_streaks);
    let remaining_reads = Arc::new(remaining_reads);
    let bundles = Arc::new(bundles);
    let chunk_cursor = Arc::new(AtomicUsize::new(0));
    let bundle_cursor = Arc::new(AtomicUsize::new(0));
    let buf_pool = Arc::new(BufferPool::new());

    let mut worker_set: JoinSet<Result<()>> = JoinSet::new();
    for worker_idx in 0..num_workers {
        let conn_c = conns[worker_idx % conns.len()].clone();
        let files_c = large_files.clone();
        let chunks_c = large_chunks.clone();
        let rpools_c = read_pools.clone();
        let streaks_c = incomp_streaks.clone();
        let rreads_c = remaining_reads.clone();
        let bundles_c = bundles.clone();
        let c_cur = chunk_cursor.clone();
        let b_cur = bundle_cursor.clone();
        let bpool_c = buf_pool.clone();
        let bdone_c = bytes_done.clone();
        let sdone_c = session_bytes.clone();
        let ptx_c = progress_tx.clone();

        worker_set.spawn(async move {
            let (mut send, mut recv) = conn_c
                .open_bi()
                .await
                .map_err(|e| LanBeamError::Protocol(format!("open worker stream: {e}")))?;

            let inflight = Arc::new(Semaphore::new(V2_INFLIGHT_PER_STREAM));
            let pending: Arc<std::sync::Mutex<VecDeque<(u64, String)>>> =
                Arc::new(std::sync::Mutex::new(VecDeque::new()));

            let inflight_w = inflight.clone();
            let pending_w = pending.clone();
            let writer = async move {
                loop {
                    let idx = c_cur.fetch_add(1, Ordering::Relaxed);
                    if idx >= chunks_c.len() {
                        break;
                    }
                    let (fidx, chunk_idx) = chunks_c[idx];
                    let file_c = files_c[fidx].clone();
                    let rpool_c = rpools_c[fidx].clone();
                    let rreads_f = rreads_c.clone();
                    let offset = chunk_idx as u64 * file_c.chunk_size as u64;
                    let raw_len = (file_c.size - offset).min(file_c.chunk_size as u64) as usize;

                    let permit = inflight_w
                        .acquire()
                        .await
                        .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                    let try_compress = compress
                        && file_c.try_compress
                        && streaks_c[fidx].load(Ordering::Relaxed) < LZ4_CIRCUIT_BREAKER_LIMIT;

                    let mut raw = bpool_c.acquire(raw_len);
                    let allow_rayon_hash = num_workers <= 2;
                    let (raw_read, chunk_hash, maybe_comp) = tokio::task::spawn_blocking(
                        move || -> std::io::Result<PreparedChunk> {
                            rpool_c.read_at(offset, &mut raw[..raw_len])?;
                            // Immediately release cached source file handles once this file's last chunk is read,
                            // preventing thousands of open ReadHandlePool descriptors on huge multi-file folders.
                            if rreads_f[fidx].fetch_sub(1, Ordering::AcqRel) == 1 {
                                rpool_c.handles.lock().unwrap().clear();
                            }
                            let hash = fast_blake3_ctx(&raw[..raw_len], allow_rayon_hash);
                            let comp = if try_compress {
                                adaptive_lz4_compress(&raw[..raw_len])
                            } else {
                                None
                            };
                            Ok((raw, hash, comp))
                        },
                    )
                    .await
                    .map_err(|e| LanBeamError::Protocol(e.to_string()))??;

                    if try_compress {
                        if maybe_comp.is_some() {
                            streaks_c[fidx].store(0, Ordering::Relaxed);
                        } else {
                            streaks_c[fidx].fetch_add(1, Ordering::Relaxed);
                        }
                    }

                    let (compressed_flag, payload_bytes): (u8, Bytes) = match maybe_comp {
                        Some(c) => {
                            bpool_c.release(raw_read);
                            (1u8, Bytes::from(c))
                        }
                        None => (
                            0u8,
                            Bytes::from_owner(PooledChunkBuf {
                                buf: raw_read,
                                len: raw_len,
                                pool: bpool_c.clone(),
                            }),
                        ),
                    };

                    let mut header = [0u8; 46];
                    header[0] = LANE_LARGE_CHUNK;
                    header[1..5].copy_from_slice(&file_c.id.to_be_bytes());
                    header[5..9].copy_from_slice(&chunk_idx.to_be_bytes());
                    header[9] = compressed_flag;
                    header[10..42].copy_from_slice(&chunk_hash);
                    header[42..46].copy_from_slice(&(payload_bytes.len() as u32).to_be_bytes());

                    {
                        let mut q = pending_w.lock().unwrap();
                        q.push_back((raw_len as u64, file_c.rel_path));
                    }
                    permit.forget();

                    let mut chunks = [Bytes::copy_from_slice(&header), payload_bytes];
                    send.write_all_chunks(&mut chunks)
                        .await
                        .map_err(|e| map_write_err("large chunk write", e))?;
                }

                loop {
                    let bidx = b_cur.fetch_add(1, Ordering::Relaxed);
                    if bidx >= bundles_c.len() {
                        break;
                    }
                    let batch = bundles_c[bidx].clone();
                    let label = format!("{} small files", batch.len());

                    let permit = inflight_w
                        .acquire()
                        .await
                        .map_err(|e| LanBeamError::Protocol(e.to_string()))?;

                    let (bundle_hash, compressed, payload, raw_sum) =
                        tokio::task::spawn_blocking(move || -> Result<([u8; 32], u8, Vec<u8>, u64)> {
                            let file_blobs: Vec<Vec<u8>> = if batch.len() >= 16 {
                                batch
                                    .par_iter()
                                    .map(|f| std::fs::read(to_extended_path(&f.source_path)))
                                    .collect::<std::io::Result<Vec<Vec<u8>>>>()?
                            } else {
                                let mut v = Vec::with_capacity(batch.len());
                                for f in &batch {
                                    v.push(std::fs::read(to_extended_path(&f.source_path))?);
                                }
                                v
                            };

                            let total_payload: usize =
                                file_blobs.iter().map(|d| 8 + d.len()).sum();
                            let mut out = Vec::with_capacity(total_payload);
                            let mut sum = 0u64;
                            for (f, data) in batch.iter().zip(file_blobs.iter()) {
                                let flen = u32::try_from(data.len()).map_err(|_| {
                                    LanBeamError::Protocol(format!(
                                        "small file exceeded 4GiB: {}",
                                        f.rel_path
                                    ))
                                })?;
                                sum += data.len() as u64;
                                out.extend_from_slice(&f.id.to_be_bytes());
                                out.extend_from_slice(&flen.to_be_bytes());
                                out.extend_from_slice(data);
                            }
                            let hash = fast_blake3(&out);
                            let (comp_flag, payload) = if compress {
                                if let Some(comp) = adaptive_lz4_compress(&out) {
                                    (1u8, comp)
                                } else {
                                    (0u8, out)
                                }
                            } else {
                                (0u8, out)
                            };
                            Ok((hash, comp_flag, payload, sum))
                        })
                        .await
                        .map_err(|e| LanBeamError::Protocol(e.to_string()))??;

                    let mut header = [0u8; 38];
                    header[0] = LANE_MICRO_BUNDLE;
                    header[1] = compressed;
                    header[2..34].copy_from_slice(&bundle_hash);
                    header[34..38].copy_from_slice(&(payload.len() as u32).to_be_bytes());

                    {
                        let mut q = pending_w.lock().unwrap();
                        q.push_back((raw_sum, label));
                    }
                    permit.forget();

                    let mut chunks = [Bytes::copy_from_slice(&header), Bytes::from(payload)];
                    send.write_all_chunks(&mut chunks)
                        .await
                        .map_err(|e| map_write_err("micro-bundle write", e))?;
                }

                send.write_all(&[FRAME_EOF])
                    .await
                    .map_err(|e| map_write_err("worker EOF write", e))?;
                send.finish()
                    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                Ok::<(), LanBeamError>(())
            };

            let reader = async move {
                let mut ack = [0u8; 10];
                loop {
                    match recv.read_exact(&mut ack).await {
                        Ok(()) => {
                            let item = pending.lock().unwrap().pop_front();
                            inflight.add_permits(1);
                            if ack[9] != 1 {
                                let ctx_label = item
                                    .as_ref()
                                    .map(|(_, l)| l.as_str())
                                    .unwrap_or("unknown");
                                return Err(LanBeamError::Protocol(format!(
                                    "receiver rejected frame for {ctx_label}"
                                )));
                            }
                            if let Some((sz, label)) = item {
                                let done = bdone_c.fetch_add(sz, Ordering::Relaxed) + sz;
                                let sdone = sdone_c.fetch_add(sz, Ordering::Relaxed) + sz;
                                emit_progress(
                                    &ptx_c,
                                    "send",
                                    done,
                                    sdone,
                                    total_bytes,
                                    start_time,
                                    &label,
                                    false,
                                    None,
                                );
                            }
                        }
                        Err(quinn::ReadExactError::FinishedEarly(_)) => break,
                        Err(e) => return Err(map_read_exact_err("worker ACK read", e)),
                    }
                }
                Ok::<(), LanBeamError>(())
            };

            tokio::try_join!(writer, reader)?;
            Ok(())
        });
    }

    while let Some(res) = worker_set.join_next().await {
        res.map_err(|e| LanBeamError::Protocol(e.to_string()))??;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn send_batch_v1(
    conn: &Connection,
    manifest: &TransferManifest,
    acceptance: &ReceiverAcceptance,
    streams: usize,
    compress: bool,
    bytes_done: Arc<AtomicU64>,
    session_bytes: Arc<AtomicU64>,
    total_bytes: u64,
    start_time: Instant,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
) -> Result<()> {
    let sem = Arc::new(Semaphore::new(streams.max(1)));
    let buf_pool = Arc::new(BufferPool::new());
    let mut join_set: JoinSet<Result<()>> = JoinSet::new();

    // 2. Lane A: Large files (>= 256 KiB) via parallel chunked streams
    for file in &manifest.large_files {
        if acceptance.skip_files.contains(&file.id) || file.size == 0 {
            bytes_done.fetch_add(file.size, Ordering::Relaxed);
            continue;
        }
        let done_chunks = acceptance
            .completed_chunks
            .get(&file.id)
            .cloned()
            .unwrap_or_default();
        let total_chunks = file.total_chunks();
        let read_pool = Arc::new(ReadHandlePool::new(file.source_path.clone()));

        for chunk_idx in 0..total_chunks {
            if done_chunks.contains(&chunk_idx) {
                let offset = chunk_idx as u64 * file.chunk_size as u64;
                let len = (file.size - offset).min(file.chunk_size as u64);
                bytes_done.fetch_add(len, Ordering::Relaxed);
                continue;
            }
            // Drain any finished tasks to keep memory O(streams) and fail fast
            while let Some(res) = join_set.try_join_next() {
                res.map_err(|e| LanBeamError::Protocol(e.to_string()))??;
            }

            let permit = sem
                .clone()
                .acquire_owned()
                .await
                .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
            let conn_c = conn.clone();
            let file_c = file.clone();
            let bytes_c = bytes_done.clone();
            let sbytes_c = session_bytes.clone();
            let ptx_c = progress_tx.clone();
            let pool_c = buf_pool.clone();
            let rpool_c = read_pool.clone();

            join_set.spawn(async move {
                let _p = permit;
                let offset = chunk_idx as u64 * file_c.chunk_size as u64;
                let raw_len = (file_c.size - offset).min(file_c.chunk_size as u64) as usize;
                let mut raw = pool_c.acquire(raw_len);
                let try_compress = compress && file_c.try_compress;
                let (raw_read, chunk_hash, maybe_comp) =
                    tokio::task::spawn_blocking(move || -> std::io::Result<PreparedChunk> {
                        rpool_c.read_at(offset, &mut raw)?;
                        let hash = *blake3::hash(&raw).as_bytes();
                        let comp = if try_compress {
                            adaptive_lz4_compress(&raw)
                        } else {
                            None
                        };
                        Ok((raw, hash, comp))
                    })
                    .await
                    .map_err(|e| LanBeamError::Protocol(e.to_string()))??;

                let (mut send, mut recv) = conn_c
                    .open_bi()
                    .await
                    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;

                let (compressed_flag, payload_slice): (u8, &[u8]) = match &maybe_comp {
                    Some(c) => (1u8, c.as_slice()),
                    None => (0u8, raw_read.as_slice()),
                };

                let mut header = [0u8; 46];
                header[0] = LANE_LARGE_CHUNK;
                header[1..5].copy_from_slice(&file_c.id.to_be_bytes());
                header[5..9].copy_from_slice(&chunk_idx.to_be_bytes());
                header[9] = compressed_flag;
                header[10..42].copy_from_slice(&chunk_hash);
                header[42..46].copy_from_slice(&(payload_slice.len() as u32).to_be_bytes());

                send.write_all(&header)
                    .await
                    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                send.write_all(payload_slice)
                    .await
                    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                send.finish()
                    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                pool_c.release(raw_read);

                let mut ack = [0u8; 1];
                recv.read_exact(&mut ack)
                    .await
                    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                if ack[0] != 1 {
                    return Err(LanBeamError::Protocol(format!(
                        "receiver rejected chunk {chunk_idx} of {}",
                        file_c.rel_path
                    )));
                }

                let done = bytes_c.fetch_add(raw_len as u64, Ordering::Relaxed) + raw_len as u64;
                let sdone = sbytes_c.fetch_add(raw_len as u64, Ordering::Relaxed) + raw_len as u64;
                emit_progress(
                    &ptx_c,
                    "send",
                    done,
                    sdone,
                    total_bytes,
                    start_time,
                    &file_c.rel_path,
                    false,
                    None,
                );
                Ok(())
            });
        }
    }

    // 3. Lane B: Small files (< 256 KiB) packed into Micro-Bundles
    let mut bundle_files: Vec<FileMeta> = Vec::new();
    let mut bundle_bytes: u64 = 0;
    for file in &manifest.small_files {
        if acceptance.skip_files.contains(&file.id) {
            bytes_done.fetch_add(file.size, Ordering::Relaxed);
            continue;
        }
        bundle_bytes += file.size;
        bundle_files.push(file.clone());
        if bundle_bytes >= MICRO_BUNDLE_TARGET_BYTES {
            let batch = std::mem::take(&mut bundle_files);
            bundle_bytes = 0;
            spawn_bundle_send(
                conn.clone(),
                sem.clone(),
                batch,
                compress,
                bytes_done.clone(),
                session_bytes.clone(),
                total_bytes,
                start_time,
                progress_tx.clone(),
                &mut join_set,
            )
            .await?;
        }
    }
    if !bundle_files.is_empty() {
        spawn_bundle_send(
            conn.clone(),
            sem.clone(),
            bundle_files,
            compress,
            bytes_done.clone(),
            session_bytes.clone(),
            total_bytes,
            start_time,
            progress_tx.clone(),
            &mut join_set,
        )
        .await?;
    }

    while let Some(res) = join_set.join_next().await {
        res.map_err(|e| LanBeamError::Protocol(e.to_string()))??;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn spawn_bundle_send(
    conn: Connection,
    sem: Arc<Semaphore>,
    batch: Vec<FileMeta>,
    compress: bool,
    bytes_done: Arc<AtomicU64>,
    session_bytes: Arc<AtomicU64>,
    total_bytes: u64,
    start_time: Instant,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
    join_set: &mut JoinSet<Result<()>>,
) -> Result<()> {
    let permit = sem
        .acquire_owned()
        .await
        .map_err(|e| LanBeamError::Protocol(e.to_string()))?;

    join_set.spawn(async move {
        let _p = permit;
        let label = format!("{} small files", batch.len());
        let (bundle_hash, compressed, payload, raw_sum) =
            tokio::task::spawn_blocking(move || -> Result<([u8; 32], u8, Vec<u8>, u64)> {
                let mut out = Vec::new();
                let mut sum = 0u64;
                for f in &batch {
                    let data = std::fs::read(to_extended_path(&f.source_path))?;
                    let flen = u32::try_from(data.len()).map_err(|_| {
                        LanBeamError::Protocol(format!("small file exceeded 4GiB: {}", f.rel_path))
                    })?;
                    sum += data.len() as u64;
                    out.extend_from_slice(&f.id.to_be_bytes());
                    out.extend_from_slice(&flen.to_be_bytes());
                    out.extend_from_slice(&data);
                }
                let hash = *blake3::hash(&out).as_bytes();
                let (comp_flag, payload) = if compress {
                    if let Some(comp) = adaptive_lz4_compress(&out) {
                        (1u8, comp)
                    } else {
                        (0u8, out)
                    }
                } else {
                    (0u8, out)
                };
                Ok((hash, comp_flag, payload, sum))
            })
            .await
            .map_err(|e| LanBeamError::Protocol(e.to_string()))??;

        let (mut send, mut recv) = conn
            .open_bi()
            .await
            .map_err(|e| LanBeamError::Protocol(e.to_string()))?;

        let mut header = [0u8; 38];
        header[0] = LANE_MICRO_BUNDLE;
        header[1] = compressed;
        header[2..34].copy_from_slice(&bundle_hash);
        header[34..38].copy_from_slice(&(payload.len() as u32).to_be_bytes());

        send.write_all(&header)
            .await
            .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
        send.write_all(&payload)
            .await
            .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
        send.finish()
            .map_err(|e| LanBeamError::Protocol(e.to_string()))?;

        let mut ack = [0u8; 1];
        recv.read_exact(&mut ack)
            .await
            .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
        if ack[0] != 1 {
            return Err(LanBeamError::Protocol("receiver rejected micro-bundle".into()));
        }

        let done = bytes_done.fetch_add(raw_sum, Ordering::Relaxed) + raw_sum;
        let sdone = session_bytes.fetch_add(raw_sum, Ordering::Relaxed) + raw_sum;
        emit_progress(
            &progress_tx,
            "send",
            done,
            sdone,
            total_bytes,
            start_time,
            &label,
            false,
            None,
        );
        Ok(())
    });
    Ok(())
}

struct FileStateTracker {
    bitfield: ResumeBitfield,
    pending_since_flush: u32,
    last_flush: Instant,
}

type QueuedChunkItem = (u32, Vec<u8>, usize, Arc<BufferPool>);

struct PreparedReceiveBatch {
    manifest: TransferManifest,
    acceptance: ReceiverAcceptance,
    file_map: HashMap<u32, Arc<ReceiveFileCtx>>,
    resumed_bytes: u64,
}

struct SeqWriteReorderState {
    next_chunk: u32,
    queued: BTreeMap<u32, (Vec<u8>, usize, Arc<BufferPool>)>,
    draining: bool,
    bypassed: bool,
}

/// Ensures multi-connection chunks write strictly sequentially from offset `0 -> EOF` to NTFS
/// so `ValidDataLength` never stalls on out-of-order zero-fills, falling back only past `SEQ_REORDER_MAX_BUFFERED`.
struct SeqWriteReorderer {
    chunk_size: u64,
    pool: Arc<FileHandlePool>,
    state: std::sync::Mutex<SeqWriteReorderState>,
    write_mu: std::sync::Mutex<()>,
}

struct DrainFlagGuard<'a>(&'a std::sync::Mutex<SeqWriteReorderState>);

impl Drop for DrainFlagGuard<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().draining = false;
    }
}

impl SeqWriteReorderer {
    fn new(chunk_size: u64, pool: Arc<FileHandlePool>, next_chunk: u32, bypassed: bool) -> Self {
        Self {
            chunk_size,
            pool,
            state: std::sync::Mutex::new(SeqWriteReorderState {
                next_chunk,
                queued: BTreeMap::new(),
                draining: false,
                bypassed,
            }),
            write_mu: std::sync::Mutex::new(()),
        }
    }

    fn write_chunk(
        &self,
        chunk_idx: u32,
        offset: u64,
        data: Vec<u8>,
        data_len: usize,
        rpool: Arc<BufferPool>,
    ) -> Result<()> {
        let mut overflow_flush: Option<Vec<QueuedChunkItem>> = None;
        let should_drain = {
            let mut st = self.state.lock().unwrap();
            if st.bypassed || chunk_idx < st.next_chunk {
                drop(st);
                let _wg = self.write_mu.lock().unwrap();
                let res = self.pool.write_at(offset, &data[..data_len]);
                rpool.release(data);
                return Ok(res?);
            }
            st.queued.insert(chunk_idx, (data, data_len, rpool));
            if st.queued.len() > SEQ_REORDER_MAX_BUFFERED {
                st.bypassed = true;
                overflow_flush = Some(
                    std::mem::take(&mut st.queued)
                        .into_iter()
                        .map(|(k, (b, l, p))| (k, b, l, p))
                        .collect(),
                );
                false
            } else if !st.draining && st.queued.contains_key(&st.next_chunk) {
                st.draining = true;
                true
            } else {
                false
            }
        };

        if let Some(items) = overflow_flush {
            let _wg = self.write_mu.lock().unwrap();
            for (cidx, buf, len, bp) in items {
                let off = cidx as u64 * self.chunk_size;
                let res = self.pool.write_at(off, &buf[..len]);
                bp.release(buf);
                res?;
            }
            return Ok(());
        }

        if !should_drain {
            return Ok(());
        }

        let _wg = self.write_mu.lock().unwrap();
        let _drain_guard = DrainFlagGuard(&self.state);
        loop {
            let batch: Vec<QueuedChunkItem> = {
                let mut st = self.state.lock().unwrap();
                let mut out = Vec::new();
                loop {
                    let key = st.next_chunk;
                    let Some((buf, len, bp)) = st.queued.remove(&key) else {
                        break;
                    };
                    out.push((key, buf, len, bp));
                    st.next_chunk += 1;
                }
                if out.is_empty() {
                    st.draining = false;
                    break;
                }
                out
            };
            for (cidx, buf, len, bp) in batch {
                let off = cidx as u64 * self.chunk_size;
                let res = self.pool.write_at(off, &buf[..len]);
                bp.release(buf);
                res?;
            }
        }
        Ok(())
    }

    fn drain_remaining(&self) -> Result<()> {
        let _wg = self.write_mu.lock().unwrap();
        let remaining: Vec<QueuedChunkItem> = {
            let mut st = self.state.lock().unwrap();
            std::mem::take(&mut st.queued)
                .into_iter()
                .map(|(k, (b, l, p))| (k, b, l, p))
                .collect()
        };
        for (cidx, buf, len, bp) in remaining {
            let off = cidx as u64 * self.chunk_size;
            let res = self.pool.write_at(off, &buf[..len]);
            bp.release(buf);
            res?;
        }
        Ok(())
    }
}

struct ReceiveFileCtx {
    meta: FileMeta,
    final_path: PathBuf,
    part_path: PathBuf,
    state_path: PathBuf,
    pool: Option<Arc<FileHandlePool>>,
    reorder: Option<Arc<SeqWriteReorderer>>,
    tracker: Option<Mutex<FileStateTracker>>,
    remaining_chunks: AtomicU32,
    finalized: AtomicBool,
    conflict_policy: ConflictPolicy,
}

impl ReceiveFileCtx {
    fn finalize_sync(&self) -> Result<()> {
        if self.finalized.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        if let Some(reorder) = &self.reorder {
            reorder.drain_remaining()?;
        }
        if self.meta.size >= crate::manifest::SMALL_FILE_THRESHOLD
            && to_extended_path(&self.part_path).exists()
        {
            if let Some(pool) = &self.pool {
                pool.handles.lock().unwrap().clear();
            }
            if let Ok(f) = OpenOptions::new()
                .write(true)
                .open(to_extended_path(&self.part_path))
            {
                let _ = f.sync_all();
            }
            if to_extended_path(&self.final_path).exists()
                && self.conflict_policy == ConflictPolicy::Overwrite
            {
                let _ = std::fs::remove_file(to_extended_path(&self.final_path));
            }
            rename_with_retry(&self.part_path, &self.final_path)?;
            let _ = std::fs::remove_file(to_extended_path(&self.state_path));
            apply_mtime(&self.final_path, self.meta.mtime_secs);
        }
        Ok(())
    }
}

impl Drop for ReceiveFileCtx {
    fn drop(&mut self) {
        // Zero-loss resume: flush any pending bitfield updates if .part still exists on early abort
        if !self.finalized.load(Ordering::Acquire)
            && to_extended_path(&self.part_path).exists()
            && let Some(tracker) = &self.tracker
            && let Ok(tr) = tracker.try_lock()
            && tr.pending_since_flush > 0
            && let Ok(encoded) = bincode::serialize(&tr.bitfield)
        {
            let _ = std::fs::write(to_extended_path(&self.state_path), encoded);
        }
    }
}

/// Receives a transfer batch (or synthetic benchmark if `lanbeam/bench-v1` ALPN was negotiated).
#[cfg_attr(not(test), allow(dead_code))]
pub async fn receive_connection(
    conn: Connection,
    out_dir: &Path,
    pin: &str,
    conflict_policy: ConflictPolicy,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
) -> Result<TransferManifest> {
    match receive_connection_with_sessions(
        conn,
        out_dir,
        pin,
        conflict_policy,
        progress_tx,
        SessionRegistry::new(),
        None,
    )
    .await?
    {
        ReceiveOutcome::Completed(m) => Ok(m),
        ReceiveOutcome::JoinedWorker => Ok(TransferManifest {
            large_files: Vec::new(),
            small_files: Vec::new(),
            total_bytes: 0,
            max_single_file: 0,
            skipped_symlinks: 0,
        }),
    }
}

/// Receives a batch of files or handles a joined `lanbeam/3` worker connection or synthetic benchmark.
pub async fn receive_connection_with_sessions(
    conn: Connection,
    out_dir: &Path,
    pin: &str,
    conflict_policy: ConflictPolicy,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
    sessions: Arc<SessionRegistry>,
    stripe_cfg: Option<ReceiverStripeConfig>,
) -> Result<ReceiveOutcome> {
    let _guard = TransferPowerAndTimerGuard::acquire();
    let start_time = Instant::now();
    let is_v5 = negotiated_v5(&conn);
    let is_v4 = negotiated_v4(&conn);
    let is_v3 = negotiated_v3(&conn);
    let is_striped_proto = is_v5 || is_v4 || is_v3;
    let is_pipelined = is_striped_proto || negotiated_v2(&conn);
    let is_bench = negotiated_bench(&conn);

    // 1. Accept first stream and distinguish secondary MAGIC_JOIN from a primary PAKE control stream
    let (mut ctrl_send, mut ctrl_recv) = conn
        .accept_bi()
        .await
        .map_err(|e| map_conn_err("accept control stream", e))?;

    let mut first = [0u8; 1];
    ctrl_recv
        .read_exact(&mut first)
        .await
        .map_err(|e| map_read_exact_err("control first byte", e))?;
    if first[0] == MAGIC_JOIN {
        let mut token = [0u8; 16];
        ctrl_recv
            .read_exact(&mut token)
            .await
            .map_err(|e| map_read_exact_err("join token read", e))?;
        if let Some(tx) = sessions.get(&token) {
            ctrl_send
                .write_all(&[1u8])
                .await
                .map_err(|e| map_write_err("join ack", e))?;
            let _ = ctrl_send.finish();
            tx.send(conn)
                .await
                .map_err(|_| LanBeamError::Protocol("transfer session already closed".into()))?;
            return Ok(ReceiveOutcome::JoinedWorker);
        }
        let _ = ctrl_send.write_all(&[0u8]).await;
        return Err(LanBeamError::Protocol("unknown session join token".into()));
    }

    let peer_pake_msg: Vec<u8> =
        read_framed_with_first_byte_stage("receiver PAKE init", &mut ctrl_recv, first[0], 4096)
            .await?;
    let pake = PakeReceiver::start(pin);
    write_framed_stage("receiver PAKE msg", &mut ctrl_send, &pake.outbound_msg).await?;
    let peer_tag: [u8; 32] = read_framed_stage("receiver PAKE tag", &mut ctrl_recv, 64).await?;
    if let Err(err) = pake.finish_and_verify(&peer_pake_msg, &peer_tag) {
        conn.close(quinn::VarInt::from_u32(401), b"Invalid Pairing PIN");
        if let Some(ptx) = &progress_tx {
            let _ = ptx.send(TransferProgress {
                direction: "receive".into(),
                bytes_done: 0,
                total_bytes: 0,
                speed_mbps: 0.0,
                current_file: "Authentication failed".into(),
                finished: true,
                error: Some("Incoming QUIC transfer rejected: invalid Pairing PIN".into()),
            });
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        return Err(err);
    }

    if is_bench {
        return receive_benchmark_after_pake(
            conn,
            ctrl_send,
            ctrl_recv,
            start_time,
            progress_tx,
            sessions,
            stripe_cfg,
        )
        .await
        .map(ReceiveOutcome::Completed);
    }

    let manifest: TransferManifest =
        read_framed_stage("receiver manifest", &mut ctrl_recv, 32 * 1024 * 1024).await?;
    let (requested_conns, skip_identical): (u8, bool) = if is_v5 {
        read_framed_stage("receiver v5 flags", &mut ctrl_recv, 32).await?
    } else if is_v4 {
        (read_framed_stage("receiver v4 conns", &mut ctrl_recv, 16).await?, false)
    } else if is_v3 {
        (4, false)
    } else {
        (1, false)
    };

    let out_dir_owned = out_dir.to_path_buf();
    let prep_res = tokio::task::spawn_blocking(move || -> Result<PreparedReceiveBatch> {
        let mut completed_chunks: HashMap<u32, HashSet<u32>> = HashMap::new();
        let mut skip_files: HashSet<u32> = HashSet::new();
        let mut resolved_paths: HashMap<u32, String> = HashMap::new();
        let mut file_map: HashMap<u32, Arc<ReceiveFileCtx>> = HashMap::new();
        let mut resumed_bytes: u64 = 0;

        let mut existing_part_bytes: u64 = 0;
        let mut planned: Vec<(FileMeta, PathBuf)> = Vec::new();
        for f in manifest.large_files.iter().chain(manifest.small_files.iter()) {
            let safe_rel = sanitize_rel_path(&f.rel_path)?;
            let orig_path = out_dir_owned.join(&safe_rel);
            if skip_identical
                && f.mtime_secs > 0
                && let Ok(meta) = std::fs::metadata(to_extended_path(&orig_path))
                && meta.is_file()
                && meta.len() == f.size
                && let Ok(mod_time) = meta.modified()
                && let Ok(dur) = mod_time.duration_since(std::time::UNIX_EPOCH)
                && dur.as_secs() == f.mtime_secs as u64
            {
                skip_files.insert(f.id);
                resolved_paths.insert(f.id, orig_path.to_string_lossy().to_string());
                resumed_bytes = resumed_bytes.saturating_add(f.size);
                continue;
            }
            let final_path =
                resolve_conflict_path(&orig_path, conflict_policy, &mut skip_files, f.id)?;
            resolved_paths.insert(f.id, final_path.to_string_lossy().to_string());
            if skip_files.contains(&f.id) {
                resumed_bytes += f.size;
                continue;
            }
            if f.size >= crate::manifest::SMALL_FILE_THRESHOLD {
                let part_path = PathBuf::from(format!("{}.lanbeam.part", final_path.display()));
                if let Ok(meta) = std::fs::metadata(to_extended_path(&part_path))
                    && meta.len() <= f.size
                {
                    existing_part_bytes = existing_part_bytes.saturating_add(meta.len());
                }
            }
            planned.push((f.clone(), final_path));
        }

        let remaining_space_needed = manifest
            .total_bytes
            .saturating_sub(resumed_bytes)
            .saturating_sub(existing_part_bytes);
        check_disk_limits(&out_dir_owned, remaining_space_needed, manifest.max_single_file)?;

        let mut created_dirs: HashSet<PathBuf> = HashSet::new();
        for (f, final_path) in planned {
            if let Some(parent) = final_path.parent()
                && created_dirs.insert(parent.to_path_buf())
            {
                std::fs::create_dir_all(to_extended_path(parent))?;
            }
            if f.size == 0 {
                let empty_f = File::create(to_extended_path(&final_path))?;
                apply_mtime_on_handle(&empty_f, f.mtime_secs);
                continue;
            }

            let part_path = PathBuf::from(format!("{}.lanbeam.part", final_path.display()));
            let state_path = PathBuf::from(format!("{}.lanbeam.state", final_path.display()));

            let (pool, reorder, tracker, remaining_chunks) =
                if f.size >= crate::manifest::SMALL_FILE_THRESHOLD {
                    let total_chunks = f.total_chunks();
                    let part_meta = std::fs::metadata(to_extended_path(&part_path)).ok();
                    let part_len = part_meta
                        .as_ref()
                        .map(|m| m.len())
                        .filter(|&l| l <= f.size)
                        .unwrap_or(0);
                    let mut bf = ResumeBitfield::new(f.size, f.chunk_size, total_chunks, f.mtime_secs);
                    let mut resumed_valid = false;
                    if part_meta.as_ref().is_some_and(|m| m.len() <= f.size)
                        && to_extended_path(&state_path).exists()
                        && let Ok(raw_state) = std::fs::read(to_extended_path(&state_path))
                        && let Ok(loaded) = bincode::deserialize::<ResumeBitfield>(&raw_state)
                        && loaded.file_size == f.size
                        && loaded.chunk_size == f.chunk_size
                        && loaded.total_chunks == total_chunks
                        && loaded.mtime_secs == f.mtime_secs
                        && loaded.bits.len() == (total_chunks as usize).div_ceil(8)
                    {
                        bf = loaded;
                        resumed_valid = true;
                    }
                    let mut done_set = if resumed_valid {
                        bf.to_hash_set()
                            .into_iter()
                            .filter(|&cidx| {
                                let start = cidx as u64 * f.chunk_size as u64;
                                let end = (start + f.chunk_size as u64).min(f.size);
                                end <= part_len
                            })
                            .collect::<HashSet<u32>>()
                    } else {
                        HashSet::new()
                    };
                    if !resumed_valid || (part_len == 0 && !done_set.is_empty()) {
                        let part_file = OpenOptions::new()
                            .create(true)
                            .write(true)
                            .truncate(true)
                            .open(to_extended_path(&part_path))?;
                        if preallocate_file_clusters(&part_file, f.size).is_err() {
                            part_file.set_len(f.size)?;
                        }
                        bf = ResumeBitfield::new(f.size, f.chunk_size, total_chunks, f.mtime_secs);
                        done_set.clear();
                    }
                    for &cidx in &done_set {
                        let offset = cidx as u64 * f.chunk_size as u64;
                        let clen = (f.size - offset).min(f.chunk_size as u64);
                        resumed_bytes += clen;
                    }
                    let mut next_seq = 0u32;
                    while done_set.contains(&next_seq) {
                        next_seq += 1;
                    }
                    let seq_bypassed = !done_set.is_empty() && done_set.iter().any(|&c| c > next_seq);
                    let remaining = total_chunks.saturating_sub(done_set.len() as u32);
                    completed_chunks.insert(f.id, done_set);
                    let handle_pool = Arc::new(FileHandlePool::new(part_path.clone()));
                    let seq_reorder = Arc::new(SeqWriteReorderer::new(
                        f.chunk_size as u64,
                        handle_pool.clone(),
                        next_seq,
                        seq_bypassed,
                    ));
                    (
                        Some(handle_pool),
                        Some(seq_reorder),
                        Some(Mutex::new(FileStateTracker {
                            bitfield: bf,
                            pending_since_flush: 0,
                            last_flush: Instant::now(),
                        })),
                        remaining,
                    )
                } else {
                    (None, None, None, 1)
                };

            let fid = f.id;
            file_map.insert(
                fid,
                Arc::new(ReceiveFileCtx {
                    meta: f,
                    final_path,
                    part_path,
                    state_path,
                    pool,
                    reorder,
                    tracker,
                    remaining_chunks: AtomicU32::new(remaining_chunks),
                    finalized: AtomicBool::new(false),
                    conflict_policy,
                }),
            );
        }

        let acceptance = ReceiverAcceptance {
            accepted: true,
            completed_chunks,
            skip_files,
            resolved_paths,
        };
        Ok(PreparedReceiveBatch {
            manifest,
            acceptance,
            file_map,
            resumed_bytes,
        })
    })
    .await
    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;

    let PreparedReceiveBatch {
        manifest,
        acceptance,
        file_map,
        resumed_bytes,
    } = match prep_res {
        Ok(ok) => ok,
        Err(err) => {
            let rejection = ReceiverAcceptance {
                accepted: false,
                completed_chunks: HashMap::new(),
                skip_files: HashSet::new(),
                resolved_paths: HashMap::new(),
            };
            let _ = write_framed(&mut ctrl_send, &rejection).await;
            let _ = write_framed(&mut ctrl_send, &err.to_string()).await;
            let _ = ctrl_send.finish();
            let _ = tokio::time::timeout(Duration::from_millis(500), ctrl_send.stopped()).await;
            return Err(err);
        }
    };
    write_framed(&mut ctrl_send, &acceptance).await?;

    let register_stripe = is_v3 || ((is_v5 || is_v4) && requested_conns > 1);
    let extra_ports_count = if is_v5 || is_v4 {
        requested_conns.saturating_sub(1).min(7) as usize
    } else if is_v3 {
        3
    } else {
        0
    };
    let mut stripe_session = setup_stripe_session(
        &conn,
        register_stripe,
        extra_ports_count,
        &sessions,
        stripe_cfg.as_ref(),
    );
    if is_striped_proto {
        write_framed(&mut ctrl_send, &stripe_session.stripe_info).await?;
    }

    let file_map = Arc::new(file_map);
    let rx_buf_pool = Arc::new(BufferPool::new());
    let bytes_done = Arc::new(AtomicU64::new(resumed_bytes));
    let session_bytes = Arc::new(AtomicU64::new(0));
    let total_bytes = manifest.total_bytes.max(1);
    let mut workers: JoinSet<Result<()>> = JoinSet::new();

    // Cancel-safe control-stream completion reader
    let (ctrl_done_tx, mut ctrl_done_rx) = tokio::sync::oneshot::channel::<Result<()>>();
    tokio::spawn(async move {
        let res = read_framed::<bool>(&mut ctrl_recv, 64).await.map(|_| ());
        let _ = ctrl_done_tx.send(res);
    });

    // 2. Accept parallel data streams across primary + secondary QUIC connections
    loop {
        tokio::select! {
            ctrl_res = &mut ctrl_done_rx => {
                ctrl_res.map_err(|_| LanBeamError::Protocol("control reader dropped".into()))??;
                break;
            }
            Some(worker_res) = workers.join_next(), if !workers.is_empty() => {
                worker_res.map_err(|e| LanBeamError::Protocol(e.to_string()))??;
            }
            incoming = stripe_session.stream_rx.recv() => {
                let Some((mut send, mut recv)) = incoming else {
                    return Err(LanBeamError::Protocol("incoming data stream channel closed".into()));
                };
                let fmap = file_map.clone();
                let bdone = bytes_done.clone();
                let sbdone = session_bytes.clone();
                let ptx = progress_tx.clone();
                let rpool = rx_buf_pool.clone();

                workers.spawn(async move {
                    loop {
                        let mut lane_buf = [0u8; 1];
                        match recv.read_exact(&mut lane_buf).await {
                            Ok(()) => {}
                            Err(quinn::ReadExactError::FinishedEarly(_)) if is_pipelined => {
                                let _ = send.finish();
                                return Ok(());
                            }
                            Err(e) => return Err(LanBeamError::Protocol(e.to_string())),
                        }

                        match lane_buf[0] {
                            FRAME_EOF if is_pipelined => {
                                let _ = send.finish();
                                return Ok(());
                            }
                            LANE_LARGE_CHUNK => {
                                let mut hdr = [0u8; 45];
                                recv.read_exact(&mut hdr)
                                    .await
                                    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                                match process_large_chunk_frame(hdr, &mut recv, &fmap, &rpool).await {
                                    Ok((file_id, chunk_idx, raw_len, rel_path)) => {
                                        if is_pipelined {
                                            let mut ack = [0u8; 10];
                                            ack[0] = LANE_LARGE_CHUNK;
                                            ack[1..5].copy_from_slice(&file_id.to_be_bytes());
                                            ack[5..9].copy_from_slice(&chunk_idx.to_be_bytes());
                                            ack[9] = 1;
                                            send.write_all(&ack)
                                                .await
                                                .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                                        } else {
                                            send.write_all(&[1u8])
                                                .await
                                                .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                                        }
                                        let done = bdone.fetch_add(raw_len, Ordering::Relaxed) + raw_len;
                                        let sdone = sbdone.fetch_add(raw_len, Ordering::Relaxed) + raw_len;
                                        emit_progress(
                                            &ptx,
                                            "receive",
                                            done,
                                            sdone,
                                            total_bytes,
                                            start_time,
                                            &rel_path,
                                            false,
                                            None,
                                        );
                                    }
                                    Err(e) => {
                                        if is_pipelined {
                                            let mut ack = [0u8; 10];
                                            ack[0] = LANE_LARGE_CHUNK;
                                            let _ = send.write_all(&ack).await;
                                        } else {
                                            let _ = send.write_all(&[0u8]).await;
                                        }
                                        return Err(e);
                                    }
                                }
                            }
                            LANE_MICRO_BUNDLE => {
                                let mut hdr = [0u8; 37];
                                recv.read_exact(&mut hdr)
                                    .await
                                    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                                match process_micro_bundle_frame(hdr, &mut recv, &fmap).await {
                                    Ok(total_written) => {
                                        if is_pipelined {
                                            let mut ack = [0u8; 10];
                                            ack[0] = LANE_MICRO_BUNDLE;
                                            ack[9] = 1;
                                            send.write_all(&ack)
                                                .await
                                                .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                                        } else {
                                            send.write_all(&[1u8])
                                                .await
                                                .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                                        }
                                        let done = bdone.fetch_add(total_written, Ordering::Relaxed) + total_written;
                                        let sdone = sbdone.fetch_add(total_written, Ordering::Relaxed) + total_written;
                                        emit_progress(
                                            &ptx,
                                            "receive",
                                            done,
                                            sdone,
                                            total_bytes,
                                            start_time,
                                            "Small-file bundle",
                                            false,
                                            None,
                                        );
                                    }
                                    Err(e) => {
                                        if is_pipelined {
                                            let mut ack = [0u8; 10];
                                            ack[0] = LANE_MICRO_BUNDLE;
                                            let _ = send.write_all(&ack).await;
                                        } else {
                                            let _ = send.write_all(&[0u8]).await;
                                        }
                                        return Err(e);
                                    }
                                }
                            }
                            other => return Err(LanBeamError::Protocol(format!("unknown lane {other}"))),
                        }

                        if !is_pipelined {
                            return Ok(());
                        }
                    }
                });
            }
        }
    };

    while let Some(res) = workers.join_next().await {
        res.map_err(|e| LanBeamError::Protocol(e.to_string()))??;
    }

    // 3. Finalize any remaining large files (e.g. 100% resumed files with 0 chunks transferred this session)
    let fmap_fin = file_map.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        for ctx in fmap_fin.values() {
            ctx.finalize_sync()?;
        }
        Ok(())
    })
    .await
    .map_err(|e| LanBeamError::Protocol(e.to_string()))??;

    write_framed(&mut ctrl_send, &true).await?;
    let _ = ctrl_send.finish();
    let _ = tokio::time::timeout(Duration::from_secs(2), ctrl_send.stopped()).await;
    for jc in stripe_session.joined_conns.lock().unwrap().drain(..) {
        jc.close(0u32.into(), b"done");
    }

    let sdone = session_bytes.load(Ordering::Relaxed);
    emit_progress(
        &progress_tx,
        "receive",
        manifest.total_bytes,
        sdone,
        manifest.total_bytes,
        start_time,
        "Complete",
        true,
        None,
    );
    Ok(ReceiveOutcome::Completed(manifest))
}

async fn process_large_chunk_frame(
    hdr: [u8; 45],
    recv: &mut RecvStream,
    fmap: &HashMap<u32, Arc<ReceiveFileCtx>>,
    rpool: &Arc<BufferPool>,
) -> Result<(u32, u32, u64, String)> {
    let file_id = u32::from_be_bytes(hdr[0..4].try_into().unwrap());
    let chunk_idx = u32::from_be_bytes(hdr[4..8].try_into().unwrap());
    let compressed = hdr[8] == 1;
    let expected_hash: [u8; 32] = hdr[9..41].try_into().unwrap();
    let payload_len = u32::from_be_bytes(hdr[41..45].try_into().unwrap()) as usize;

    if payload_len > MAX_CHUNK_WIRE_LEN {
        return Err(LanBeamError::Protocol(format!(
            "chunk payload {payload_len} exceeds limit {MAX_CHUNK_WIRE_LEN}"
        )));
    }
    let ctx = fmap
        .get(&file_id)
        .ok_or_else(|| LanBeamError::Protocol(format!("unknown file_id {file_id}")))?
        .clone();
    if chunk_idx >= ctx.meta.total_chunks() {
        return Err(LanBeamError::Protocol(format!(
            "chunk_idx {chunk_idx} out of range for file_id {file_id}"
        )));
    }

    let mut payload = rpool.acquire(payload_len);
    recv.read_exact(&mut payload[..payload_len])
        .await
        .map_err(|e| LanBeamError::Protocol(e.to_string()))?;

    let pool = ctx
        .pool
        .as_ref()
        .ok_or_else(|| LanBeamError::Protocol("missing handle pool".into()))?
        .clone();
    let reorder = ctx.reorder.clone();
    let offset = chunk_idx as u64 * ctx.meta.chunk_size as u64;
    let rpool_ret = rpool.clone();

    let raw_len = tokio::task::spawn_blocking(move || -> Result<u64> {
        let (raw, raw_len) = if compressed {
            if payload_len < 4 {
                rpool_ret.release(payload);
                return Err(LanBeamError::Protocol("truncated lz4 chunk".into()));
            }
            let uncomp_len = u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
            if uncomp_len > MAX_CHUNK_WIRE_LEN {
                rpool_ret.release(payload);
                return Err(LanBeamError::Protocol(format!(
                    "uncompressed chunk size {uncomp_len} exceeds limit"
                )));
            }
            let dec = lz4_flex::decompress_size_prepended(&payload[..payload_len])
                .map_err(|e| LanBeamError::Protocol(format!("lz4 decompress: {e}")))?;
            rpool_ret.release(payload);
            let dlen = dec.len();
            (dec, dlen)
        } else {
            (payload, payload_len)
        };

        let actual_hash = fast_blake3(&raw[..raw_len]);
        if actual_hash != expected_hash {
            rpool_ret.release(raw);
            return Err(LanBeamError::IntegrityMismatch {
                context: format!("file_id={file_id} chunk={chunk_idx}"),
                expected: hex::encode(expected_hash),
                actual: hex::encode(actual_hash),
            });
        }

        if let Some(seq) = reorder {
            seq.write_chunk(chunk_idx, offset, raw, raw_len, rpool_ret)?;
        } else {
            let write_res = pool.write_at(offset, &raw[..raw_len]);
            rpool_ret.release(raw);
            write_res?;
        }
        Ok(raw_len as u64)
    })
    .await
    .map_err(|e| LanBeamError::Protocol(e.to_string()))??;

    let mut is_new_chunk = true;
    if let Some(tracker) = &ctx.tracker {
        let mut tr = tracker.lock().await;
        is_new_chunk = !tr.bitfield.contains(chunk_idx);
        tr.bitfield.mark(chunk_idx);
        tr.pending_since_flush += 1;
        if tr.pending_since_flush >= STATE_FLUSH_CHUNKS
            || tr.last_flush.elapsed() >= STATE_FLUSH_INTERVAL
        {
            if let Ok(encoded) = bincode::serialize(&tr.bitfield) {
                let sp = to_extended_path(&ctx.state_path);
                let _ = tokio::task::spawn_blocking(move || std::fs::write(sp, encoded)).await;
            }
            tr.pending_since_flush = 0;
            tr.last_flush = Instant::now();
        }
    }

    if is_new_chunk && ctx.remaining_chunks.fetch_sub(1, Ordering::AcqRel) == 1 {
        let ctx_fin = ctx.clone();
        tokio::task::spawn_blocking(move || ctx_fin.finalize_sync())
            .await
            .map_err(|e| LanBeamError::Protocol(e.to_string()))??;
    }

    Ok((file_id, chunk_idx, raw_len, ctx.meta.rel_path.clone()))
}

async fn process_micro_bundle_frame(
    hdr: [u8; 37],
    recv: &mut RecvStream,
    fmap: &HashMap<u32, Arc<ReceiveFileCtx>>,
) -> Result<u64> {
    let compressed = hdr[0] == 1;
    let expected_hash: [u8; 32] = hdr[1..33].try_into().unwrap();
    let payload_len = u32::from_be_bytes(hdr[33..37].try_into().unwrap()) as usize;

    if payload_len > MAX_BUNDLE_WIRE_LEN {
        return Err(LanBeamError::Protocol(format!(
            "micro-bundle payload {payload_len} exceeds limit {MAX_BUNDLE_WIRE_LEN}"
        )));
    }

    let mut payload = vec![0u8; payload_len];
    recv.read_exact(&mut payload)
        .await
        .map_err(|e| LanBeamError::Protocol(e.to_string()))?;

    let fmap_c = fmap.clone();
    tokio::task::spawn_blocking(move || -> Result<u64> {
        let raw = if compressed {
            if payload.len() < 4 {
                return Err(LanBeamError::Protocol("truncated lz4 bundle".into()));
            }
            let uncomp_len = u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
            if uncomp_len > MAX_BUNDLE_WIRE_LEN {
                return Err(LanBeamError::Protocol(format!(
                    "uncompressed bundle size {uncomp_len} exceeds limit"
                )));
            }
            lz4_flex::decompress_size_prepended(&payload)
                .map_err(|e| LanBeamError::Protocol(format!("lz4 bundle: {e}")))?
        } else {
            payload
        };

        let actual_hash = fast_blake3(&raw);
        if actual_hash != expected_hash {
            return Err(LanBeamError::IntegrityMismatch {
                context: "micro-bundle".into(),
                expected: hex::encode(expected_hash),
                actual: hex::encode(actual_hash),
            });
        }

        let mut cursor = 0usize;
        let mut entries: Vec<(&ReceiveFileCtx, usize, usize)> = Vec::new();
        let mut total_written = 0u64;
        while cursor + 8 <= raw.len() {
            let fid = u32::from_be_bytes(raw[cursor..cursor + 4].try_into().unwrap());
            let flen = u32::from_be_bytes(raw[cursor + 4..cursor + 8].try_into().unwrap()) as usize;
            cursor += 8;
            if cursor + flen > raw.len() {
                return Err(LanBeamError::Protocol("truncated micro-bundle entry".into()));
            }
            let ctx = fmap_c
                .get(&fid)
                .ok_or_else(|| LanBeamError::Protocol(format!("unknown bundle file_id {fid}")))?;
            entries.push((ctx.as_ref(), cursor, cursor + flen));
            cursor += flen;
            total_written += flen as u64;
        }
        if cursor != raw.len() {
            return Err(LanBeamError::Protocol("trailing bytes in micro-bundle".into()));
        }

        if entries.len() >= 16 {
            entries
                .par_iter()
                .try_for_each(|(ctx, start, end)| -> std::io::Result<()> {
                    let mut out_f = File::create(to_extended_path(&ctx.final_path))?;
                    out_f.write_all(&raw[*start..*end])?;
                    apply_mtime_on_handle(&out_f, ctx.meta.mtime_secs);
                    ctx.finalized.store(true, Ordering::Release);
                    Ok(())
                })?;
        } else {
            for (ctx, start, end) in entries {
                let mut out_f = File::create(to_extended_path(&ctx.final_path))?;
                out_f.write_all(&raw[start..end])?;
                apply_mtime_on_handle(&out_f, ctx.meta.mtime_secs);
                ctx.finalized.store(true, Ordering::Release);
            }
        }
        Ok(total_written)
    })
    .await
    .map_err(|e| LanBeamError::Protocol(e.to_string()))?
}

/// Runs a zero-disk synthetic QUIC throughput benchmark against a peer running `receive` or `web`.
/// Runs a zero-disk synthetic QUIC throughput benchmark against a peer running `receive` or `web`.
#[cfg_attr(not(test), allow(dead_code))]
pub async fn send_benchmark(
    conn: &Connection,
    total_mb: u64,
    streams: usize,
    pin: &str,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
) -> Result<(u64, Duration)> {
    send_benchmark_striped(conn, None, total_mb, streams, pin, progress_tx).await
}

/// Runs a zero-disk synthetic QUIC throughput benchmark, striping across `stripe.conns`
/// when `lanbeam/bench-v2` is negotiated.
pub async fn send_benchmark_striped(
    conn: &Connection,
    stripe: Option<StripeTarget>,
    total_mb: u64,
    streams: usize,
    pin: &str,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
) -> Result<(u64, Duration)> {
    let _guard = TransferPowerAndTimerGuard::acquire();
    let total_bytes = total_mb.max(1) * 1024 * 1024;
    let chunk_size: usize = 2 * 1024 * 1024;
    let total_chunks = total_bytes.div_ceil(chunk_size as u64) as usize;

    let (mut ctrl_send, mut ctrl_recv) = conn
        .open_bi()
        .await
        .map_err(|e| LanBeamError::Protocol(format!("open bench control: {e}")))?;

    let pake = PakeSender::start(pin);
    write_framed(&mut ctrl_send, &pake.outbound_msg).await?;
    let peer_pake_msg: Vec<u8> = read_framed(&mut ctrl_recv, 4096).await?;
    let confirm_tag = pake.finish(&peer_pake_msg)?;
    write_framed(&mut ctrl_send, &confirm_tag).await?;
    write_framed(&mut ctrl_send, &(total_bytes, chunk_size as u32)).await?;
    let accepted: bool = read_framed(&mut ctrl_recv, 64).await?;
    if !accepted {
        return Err(LanBeamError::Rejected);
    }

    let is_bench_v2 = negotiated_bench_v2(conn);
    let mut conns = vec![conn.clone()];
    let mut extra_endpoints = Vec::new();
    let mut extra_conns = Vec::new();
    if is_bench_v2 {
        let stripe_info: SessionStripeInfo = read_framed(&mut ctrl_recv, 4096).await?;
        if let Some(target) = stripe.as_ref()
            && target.conns > 1
        {
            let (eps, joined) =
                connect_secondary_connections(target, &stripe_info, ALPN_BENCH_V2.to_vec()).await;
            for c in &joined {
                conns.push(c.clone());
            }
            extra_endpoints = eps;
            extra_conns = joined;
        }
    }

    let start_time = Instant::now();
    let num_workers = streams
        .max(conns.len().min(total_chunks.max(1)))
        .clamp(1, 16)
        .min(total_chunks.max(1));
    let chunk_cursor = Arc::new(AtomicUsize::new(0));
    let bytes_done = Arc::new(AtomicU64::new(0));
    let template = Bytes::from(vec![0x5Au8; chunk_size]);
    let template_hash = fast_blake3_ctx(&template, true);

    let mut worker_set: JoinSet<Result<()>> = JoinSet::new();
    for worker_idx in 0..num_workers {
        let conn_c = conns[worker_idx % conns.len()].clone();
        let cur_c = chunk_cursor.clone();
        let bdone_c = bytes_done.clone();
        let tmpl_c = template.clone();
        let ptx_c = progress_tx.clone();

        worker_set.spawn(async move {
            let (mut send, mut recv) = conn_c
                .open_bi()
                .await
                .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
            let inflight = Arc::new(Semaphore::new(V2_INFLIGHT_PER_STREAM));
            let pending: Arc<std::sync::Mutex<VecDeque<u64>>> =
                Arc::new(std::sync::Mutex::new(VecDeque::new()));
            let inflight_w = inflight.clone();
            let pending_w = pending.clone();

            let writer = async move {
                loop {
                    let idx = cur_c.fetch_add(1, Ordering::Relaxed);
                    if idx >= total_chunks {
                        break;
                    }
                    let offset = idx as u64 * chunk_size as u64;
                    let len = (total_bytes - offset).min(chunk_size as u64) as usize;
                    let hash = if len == chunk_size {
                        template_hash
                    } else {
                        fast_blake3(&tmpl_c[..len])
                    };
                    let permit = inflight_w
                        .acquire()
                        .await
                        .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                    let mut hdr = [0u8; 41];
                    hdr[0] = LANE_LARGE_CHUNK;
                    hdr[1..5].copy_from_slice(&(idx as u32).to_be_bytes());
                    hdr[5..37].copy_from_slice(&hash);
                    hdr[37..41].copy_from_slice(&(len as u32).to_be_bytes());
                    pending_w.lock().unwrap().push_back(len as u64);
                    permit.forget();
                    let mut chunks = [Bytes::copy_from_slice(&hdr), tmpl_c.slice(..len)];
                    send.write_all_chunks(&mut chunks)
                        .await
                        .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                }
                send.write_all(&[FRAME_EOF])
                    .await
                    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                send.finish()
                    .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                Ok::<(), LanBeamError>(())
            };

            let reader = async move {
                let mut ack = [0u8; 5];
                loop {
                    match recv.read_exact(&mut ack).await {
                        Ok(()) => {
                            let sz = pending.lock().unwrap().pop_front().unwrap_or(0);
                            inflight.add_permits(1);
                            if ack[4] != 1 {
                                return Err(LanBeamError::Protocol("bench chunk rejected".into()));
                            }
                            let done = bdone_c.fetch_add(sz, Ordering::Relaxed) + sz;
                            emit_progress(
                                &ptx_c,
                                "bench",
                                done,
                                done,
                                total_bytes,
                                start_time,
                                "Synthetic link benchmark",
                                false,
                                None,
                            );
                        }
                        Err(quinn::ReadExactError::FinishedEarly(_)) => break,
                        Err(e) => return Err(map_read_exact_err("worker ACK read", e)),
                    }
                }
                Ok::<(), LanBeamError>(())
            };

            tokio::try_join!(writer, reader)?;
            Ok(())
        });
    }

    while let Some(res) = worker_set.join_next().await {
        res.map_err(|e| LanBeamError::Protocol(e.to_string()))??;
    }

    write_framed(&mut ctrl_send, &true).await?;
    let _ = ctrl_send.finish();
    let _: bool = read_framed(&mut ctrl_recv, 64).await?;
    let elapsed = start_time.elapsed();
    for c in extra_conns {
        c.close(0u32.into(), b"bench-done");
    }
    for ep in extra_endpoints {
        let _ = tokio::time::timeout(Duration::from_millis(500), ep.wait_idle()).await;
    }
    conn.close(0u32.into(), b"bench-done");
    Ok((total_bytes, elapsed))
}

async fn receive_benchmark_after_pake(
    conn: Connection,
    mut ctrl_send: SendStream,
    mut ctrl_recv: RecvStream,
    start_time: Instant,
    progress_tx: Option<broadcast::Sender<TransferProgress>>,
    sessions: Arc<SessionRegistry>,
    stripe_cfg: Option<ReceiverStripeConfig>,
) -> Result<TransferManifest> {
    let is_bench_v2 = negotiated_bench_v2(&conn);
    let (total_bytes, _chunk_size): (u64, u32) = read_framed(&mut ctrl_recv, 64).await?;
    write_framed(&mut ctrl_send, &true).await?;

    let mut stripe_session = setup_stripe_session(
        &conn,
        is_bench_v2,
        if is_bench_v2 { 5 } else { 0 },
        &sessions,
        stripe_cfg.as_ref(),
    );
    if is_bench_v2 {
        write_framed(&mut ctrl_send, &stripe_session.stripe_info).await?;
    }

    let (ctrl_done_tx, mut ctrl_done_rx) = tokio::sync::oneshot::channel::<Result<()>>();
    tokio::spawn(async move {
        let res = read_framed::<bool>(&mut ctrl_recv, 64).await.map(|_| ());
        let _ = ctrl_done_tx.send(res);
    });

    let bytes_done = Arc::new(AtomicU64::new(0));
    let rpool = Arc::new(BufferPool::new());
    let mut workers: JoinSet<Result<()>> = JoinSet::new();

    loop {
        tokio::select! {
            ctrl_res = &mut ctrl_done_rx => {
                ctrl_res.map_err(|_| LanBeamError::Protocol("bench control dropped".into()))??;
                break;
            }
            Some(wres) = workers.join_next(), if !workers.is_empty() => {
                wres.map_err(|e| LanBeamError::Protocol(e.to_string()))??;
            }
            incoming = stripe_session.stream_rx.recv() => {
                let Some((mut send, mut recv)) = incoming else {
                    return Err(LanBeamError::Protocol("bench stream channel closed".into()));
                };
                let bdone = bytes_done.clone();
                let rpool_c = rpool.clone();
                let ptx = progress_tx.clone();
                workers.spawn(async move {
                    loop {
                        let mut tag = [0u8; 1];
                        match recv.read_exact(&mut tag).await {
                            Ok(()) => {}
                            Err(quinn::ReadExactError::FinishedEarly(_)) => {
                                let _ = send.finish();
                                return Ok(());
                            }
                            Err(e) => return Err(LanBeamError::Protocol(e.to_string())),
                        }
                        if tag[0] == FRAME_EOF {
                            let _ = send.finish();
                            return Ok(());
                        }
                        if tag[0] != LANE_LARGE_CHUNK {
                            return Err(LanBeamError::Protocol("invalid bench frame".into()));
                        }
                        let mut hdr = [0u8; 40];
                        recv.read_exact(&mut hdr)
                            .await
                            .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                        let idx_bytes: [u8; 4] = hdr[0..4].try_into().unwrap();
                        let expected_hash: [u8; 32] = hdr[4..36].try_into().unwrap();
                        let len = u32::from_be_bytes(hdr[36..40].try_into().unwrap()) as usize;
                        if len > MAX_CHUNK_WIRE_LEN {
                            return Err(LanBeamError::Protocol("bench frame too large".into()));
                        }
                        let mut buf = rpool_c.acquire(len);
                        recv.read_exact(&mut buf[..len])
                            .await
                            .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                        let rpool_ret = rpool_c.clone();
                        let ok = tokio::task::spawn_blocking(move || {
                            let matched = fast_blake3(&buf[..len]) == expected_hash;
                            rpool_ret.release(buf);
                            matched
                        })
                        .await
                        .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                        let mut ack = [0u8; 5];
                        ack[0..4].copy_from_slice(&idx_bytes);
                        ack[4] = if ok { 1 } else { 0 };
                        send.write_all(&ack)
                            .await
                            .map_err(|e| LanBeamError::Protocol(e.to_string()))?;
                        if !ok {
                            return Err(LanBeamError::Protocol("bench hash mismatch".into()));
                        }
                        let done = bdone.fetch_add(len as u64, Ordering::Relaxed) + len as u64;
                        emit_progress(
                            &ptx,
                            "bench",
                            done,
                            done,
                            total_bytes.max(1),
                            start_time,
                            "Synthetic link benchmark",
                            false,
                            None,
                        );
                    }
                });
            }
        }
    }

    while let Some(res) = workers.join_next().await {
        res.map_err(|e| LanBeamError::Protocol(e.to_string()))??;
    }
    write_framed(&mut ctrl_send, &true).await?;
    let _ = ctrl_send.finish();
    let _ = tokio::time::timeout(Duration::from_secs(2), ctrl_send.stopped()).await;
    for jc in stripe_session.joined_conns.lock().unwrap().drain(..) {
        jc.close(0u32.into(), b"bench-done");
    }

    Ok(TransferManifest {
        large_files: Vec::new(),
        small_files: Vec::new(),
        total_bytes,
        max_single_file: 0,
        skipped_symlinks: 0,
    })
}

pub(crate) fn resolve_conflict_path(
    target: &Path,
    policy: ConflictPolicy,
    skip_files: &mut HashSet<u32>,
    file_id: u32,
) -> Result<PathBuf> {
    if !to_extended_path(target).exists() {
        return Ok(target.to_path_buf());
    }
    match policy {
        ConflictPolicy::Overwrite => Ok(target.to_path_buf()),
        ConflictPolicy::Skip => {
            skip_files.insert(file_id);
            Ok(target.to_path_buf())
        }
        ConflictPolicy::Rename => {
            let parent = target.parent().unwrap_or_else(|| Path::new("."));
            let stem = target
                .file_stem()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_else(|| "file".to_string());
            let ext = target
                .extension()
                .map(|e| format!(".{}", e.to_string_lossy()))
                .unwrap_or_default();
            let mut idx = 1usize;
            loop {
                let cand = parent.join(format!("{stem} ({idx}){ext}"));
                if !to_extended_path(&cand).exists() {
                    return Ok(cand);
                }
                idx += 1;
            }
        }
    }
}

fn apply_mtime(path: &Path, mtime_secs: i64) {
    if mtime_secs > 0
        && let Some(ts) = UNIX_EPOCH.checked_add(Duration::from_secs(mtime_secs as u64))
        && let Ok(f) = OpenOptions::new().write(true).open(to_extended_path(path))
    {
        let _ = f.set_modified(ts);
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_progress(
    tx: &Option<broadcast::Sender<TransferProgress>>,
    direction: &str,
    bytes_done: u64,
    session_bytes: u64,
    total_bytes: u64,
    start_time: Instant,
    current_file: &str,
    finished: bool,
    error: Option<String>,
) {
    if let Some(sender) = tx {
        let elapsed = start_time.elapsed().as_secs_f64().max(0.001);
        let speed_mbps = (session_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
        let _ = sender.send(TransferProgress {
            direction: direction.to_string(),
            bytes_done,
            total_bytes,
            speed_mbps,
            current_file: current_file.to_string(),
            finished,
            error,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::NodeIdentity;
    use crate::manifest::build_manifest;
    use crate::transport::{CongestionMode, connect_to_peer, start_quic_servers};
    use std::net::Ipv4Addr;

    #[test]
    fn independent_handles_have_zero_cursor_race() {
        let dir = std::env::temp_dir().join("lanbeam_cursor_race_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file_path = dir.join("test.bin");
        let f = File::create(&file_path).unwrap();
        f.set_len(8 * 1024 * 1024).unwrap();
        drop(f);

        let pool = Arc::new(FileHandlePool::new(file_path.clone()));
        let mut threads = Vec::new();
        for i in 0..8u8 {
            let p = pool.clone();
            threads.push(std::thread::spawn(move || {
                let buf = vec![i + 1; 1024 * 1024];
                p.write_at(i as u64 * 1024 * 1024, &buf).unwrap();
            }));
        }
        for t in threads {
            t.join().unwrap();
        }
        drop(pool);

        let data = std::fs::read(&file_path).unwrap();
        for i in 0..8usize {
            let slice = &data[i * 1024 * 1024..(i + 1) * 1024 * 1024];
            assert!(slice.iter().all(|&b| b == (i as u8 + 1)));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn end_to_end_quic_dual_lane_transfer() {
        let base = std::env::temp_dir().join("lanbeam_e2e_test");
        let _ = std::fs::remove_dir_all(&base);
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();

        File::create(src_dir.join("empty.txt")).unwrap();
        std::fs::write(src_dir.join("hello.txt"), b"hello direct lan! ".repeat(100)).unwrap();
        let large_data: Vec<u8> = (0..1_200_000).map(|i| (i % 251) as u8).collect();
        std::fs::write(src_dir.join("large.bin"), &large_data).unwrap();

        let id = NodeIdentity::generate().unwrap();
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "123-456";

        let dst_clone = dst_dir.clone();
        let recv_task = tokio::spawn(async move {
            let conn = rx.recv().await.unwrap();
            receive_connection(conn, &dst_clone, pin, ConflictPolicy::Overwrite, None).await
        });

        let manifest = build_manifest(std::slice::from_ref(&src_dir)).unwrap();
        let (ep, conn) = connect_to_peer(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
        )
        .await
        .unwrap();

        let (send_res, recv_res) = tokio::join!(
            send_batch(&conn, &manifest, pin, 4, true, None),
            recv_task
        );
        send_res.unwrap();
        recv_res.unwrap().unwrap();
        ep.wait_idle().await;

        assert_eq!(std::fs::read(dst_dir.join("src/empty.txt")).unwrap().len(), 0);
        assert_eq!(
            std::fs::read(dst_dir.join("src/hello.txt")).unwrap(),
            b"hello direct lan! ".repeat(100)
        );
        assert_eq!(std::fs::read(dst_dir.join("src/large.bin")).unwrap(), large_data);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn resume_after_interruption_skips_completed_chunks() {
        let base = std::env::temp_dir().join("lanbeam_resume_test");
        let _ = std::fs::remove_dir_all(&base);
        let src_file = base.join("big.bin");
        let dst_dir = base.join("dst");
        std::fs::create_dir_all(&dst_dir).unwrap();

        let data: Vec<u8> = (0..2_000_000).map(|i| (i % 251) as u8).collect();
        std::fs::write(&src_file, &data).unwrap();

        // Pre-populate chunk 0 & 1 of 4 in .lanbeam.part and .lanbeam.state
        let part_path = dst_dir.join("big.bin.lanbeam.part");
        let state_path = dst_dir.join("big.bin.lanbeam.state");
        let mut pf = File::create(&part_path).unwrap();
        pf.set_len(data.len() as u64).unwrap();
        pf.write_all(&data[..1024 * 1024]).unwrap(); // First 2 chunks (512 KiB each)
        drop(pf);

        let mut bf = ResumeBitfield::new(data.len() as u64, 512 * 1024, 4, 0);
        bf.mark(0);
        bf.mark(1);
        std::fs::write(&state_path, bincode::serialize(&bf).unwrap()).unwrap();

        let id = NodeIdentity::generate().unwrap();
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "777-888";

        let dst_clone = dst_dir.clone();
        let recv_task = tokio::spawn(async move {
            let conn = rx.recv().await.unwrap();
            receive_connection(conn, &dst_clone, pin, ConflictPolicy::Overwrite, None).await
        });

        let mut manifest = build_manifest(&[src_file]).unwrap();
        manifest.large_files[0].mtime_secs = 0;
        let (ep, conn) = connect_to_peer(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
        )
        .await
        .unwrap();

        let (send_res, recv_res) = tokio::join!(
            send_batch(&conn, &manifest, pin, 4, false, None),
            recv_task
        );
        send_res.unwrap();
        recv_res.unwrap().unwrap();
        ep.wait_idle().await;

        assert!(!part_path.exists());
        assert!(!state_path.exists());
        assert_eq!(std::fs::read(dst_dir.join("big.bin")).unwrap(), data);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn wrong_pin_rejected_over_quic() {
        let base = std::env::temp_dir().join("lanbeam_wrong_pin_test");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let src_file = base.join("secret.txt");
        std::fs::write(&src_file, b"top secret").unwrap();

        let id = NodeIdentity::generate().unwrap();
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();

        let dst_clone = base.join("dst");
        let recv_task = tokio::spawn(async move {
            let conn = rx.recv().await.unwrap();
            receive_connection(conn, &dst_clone, "111-222", ConflictPolicy::Rename, None).await
        });

        let manifest = build_manifest(&[src_file]).unwrap();
        let (_ep, conn) = connect_to_peer(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
        )
        .await
        .unwrap();

        let (send_res, recv_res) = tokio::join!(
            send_batch(&conn, &manifest, "999-000", 2, false, None),
            recv_task
        );
        assert!(
            matches!(send_res, Err(LanBeamError::AuthFailed)),
            "expected explicit AuthFailed on wrong PIN, got: {send_res:?}"
        );
        assert!(matches!(recv_res.unwrap(), Err(LanBeamError::AuthFailed)));
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn conflict_policy_rename_preserves_existing() {
        let base = std::env::temp_dir().join("lanbeam_conflict_test");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let orig = base.join("report.txt");
        std::fs::write(&orig, b"old").unwrap();

        let mut skip = HashSet::new();
        let resolved = resolve_conflict_path(&orig, ConflictPolicy::Rename, &mut skip, 0).unwrap();
        assert_eq!(resolved, base.join("report (1).txt"));
        assert!(skip.is_empty());
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn throughput_loopback_benchmark() {
        let base = std::env::temp_dir().join("lanbeam_bench_test");
        let _ = std::fs::remove_dir_all(&base);
        let src_file = base.join("32mb.bin");
        let dst_dir = base.join("dst");
        std::fs::create_dir_all(&dst_dir).unwrap();

        let data = vec![0xABu8; 32 * 1024 * 1024];
        std::fs::write(&src_file, &data).unwrap();

        let id = NodeIdentity::generate().unwrap();
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "555-666";

        let dst_clone = dst_dir.clone();
        let recv_task = tokio::spawn(async move {
            let conn = rx.recv().await.unwrap();
            receive_connection(conn, &dst_clone, pin, ConflictPolicy::Overwrite, None).await
        });

        let manifest = build_manifest(&[src_file]).unwrap();
        let (ep, conn) = connect_to_peer(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
        )
        .await
        .unwrap();

        let t0 = Instant::now();
        let (send_res, recv_res) = tokio::join!(
            send_batch(&conn, &manifest, pin, 16, false, None),
            recv_task
        );
        send_res.unwrap();
        recv_res.unwrap().unwrap();
        let secs = t0.elapsed().as_secs_f64().max(0.001);
        println!("32 MiB loopback QUIC throughput (16 streams): {:.1} MB/s ({:.3}s)", 32.0 / secs, secs);
        ep.wait_idle().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn zero_loss_resume_flush_on_drop() {
        let dir = std::env::temp_dir().join("lanbeam_drop_flush_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let part_path = dir.join("f.bin.lanbeam.part");
        let state_path = dir.join("f.bin.lanbeam.state");
        std::fs::write(&part_path, b"partial").unwrap();

        {
            let mut bf = ResumeBitfield::new(1024 * 1024, 512 * 1024, 2, 0);
            bf.mark(0);
            let _ctx = ReceiveFileCtx {
                meta: FileMeta {
                    id: 0,
                    rel_path: "f.bin".into(),
                    size: 1024 * 1024,
                    chunk_size: 512 * 1024,
                    mtime_secs: 0,
                    try_compress: false,
                    source_path: PathBuf::new(),
                },
                final_path: dir.join("f.bin"),
                part_path: part_path.clone(),
                state_path: state_path.clone(),
                pool: None,
                reorder: None,
                tracker: Some(Mutex::new(FileStateTracker {
                    bitfield: bf,
                    pending_since_flush: 1,
                    last_flush: Instant::now(),
                })),
                remaining_chunks: AtomicU32::new(1),
                finalized: AtomicBool::new(false),
                conflict_policy: ConflictPolicy::Overwrite,
            };
        }

        let loaded: ResumeBitfield =
            bincode::deserialize(&std::fs::read(&state_path).unwrap()).unwrap();
        assert!(loaded.contains(0));
        assert!(!loaded.contains(1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rejects_oversized_chunk_payload_length() {
        let base = std::env::temp_dir().join("lanbeam_oversized_chunk_test");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let src_file = base.join("big.bin");
        std::fs::write(&src_file, vec![1u8; 600 * 1024]).unwrap();

        let id = NodeIdentity::generate().unwrap();
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "222-333";

        let dst_clone = base.join("dst");
        let recv_task = tokio::spawn(async move {
            let conn = rx.recv().await.unwrap();
            receive_connection(conn, &dst_clone, pin, ConflictPolicy::Overwrite, None).await
        });

        let manifest = build_manifest(&[src_file]).unwrap();
        let (_ep, conn) = connect_to_peer(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
        )
        .await
        .unwrap();

        let (mut ctrl_send, mut ctrl_recv) = conn.open_bi().await.unwrap();
        let pake = PakeSender::start(pin);
        write_framed(&mut ctrl_send, &pake.outbound_msg).await.unwrap();
        let peer_msg: Vec<u8> = read_framed(&mut ctrl_recv, 4096).await.unwrap();
        let tag = pake.finish(&peer_msg).unwrap();
        write_framed(&mut ctrl_send, &tag).await.unwrap();
        write_framed(&mut ctrl_send, &manifest).await.unwrap();
        if negotiated_v5(&conn) {
            write_framed(&mut ctrl_send, &(1u8, false)).await.unwrap();
        } else if negotiated_v4(&conn) {
            write_framed(&mut ctrl_send, &1u8).await.unwrap();
        }
        let _acc: ReceiverAcceptance = read_framed(&mut ctrl_recv, 1024 * 1024).await.unwrap();

        let (mut data_send, mut data_recv) = conn.open_bi().await.unwrap();
        let mut bad_hdr = [0u8; 46];
        bad_hdr[0] = LANE_LARGE_CHUNK;
        bad_hdr[1..5].copy_from_slice(&0u32.to_be_bytes());
        bad_hdr[5..9].copy_from_slice(&0u32.to_be_bytes());
        bad_hdr[42..46].copy_from_slice(&(u32::MAX).to_be_bytes());
        data_send.write_all(&bad_hdr).await.unwrap();
        if negotiated_v5(&conn) || negotiated_v4(&conn) || negotiated_v3(&conn) || negotiated_v2(&conn) {
            let mut ack = [1u8; 10];
            let _ = data_recv.read_exact(&mut ack).await;
            assert_eq!(ack[9], 0);
        } else {
            let mut ack = [1u8; 1];
            let _ = data_recv.read_exact(&mut ack).await;
            assert_eq!(ack[0], 0);
        }

        assert!(recv_task.await.unwrap().is_err());
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn v1_alpn_fallback_compatibility() {
        let base = std::env::temp_dir().join("lanbeam_v1_compat_test");
        let _ = std::fs::remove_dir_all(&base);
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();
        let data: Vec<u8> = (0..700_000).map(|i| (i % 251) as u8).collect();
        std::fs::write(src_dir.join("v1.bin"), &data).unwrap();
        std::fs::write(src_dir.join("small.txt"), b"v1 small file").unwrap();

        let id = NodeIdentity::generate().unwrap();
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "321-654";

        let dst_clone = dst_dir.clone();
        let recv_task = tokio::spawn(async move {
            let conn = rx.recv().await.unwrap();
            receive_connection(conn, &dst_clone, pin, ConflictPolicy::Overwrite, None).await
        });

        let manifest = build_manifest(std::slice::from_ref(&src_dir)).unwrap();
        let (ep, conn) = crate::transport::connect_to_peer_with_alpn(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
            vec![crate::transport::ALPN_V1.to_vec()],
        )
        .await
        .unwrap();
        assert!(!negotiated_v2(&conn));

        let (send_res, recv_res) = tokio::join!(
            send_batch(&conn, &manifest, pin, 4, true, None),
            recv_task
        );
        send_res.unwrap();
        recv_res.unwrap().unwrap();
        ep.wait_idle().await;
        assert_eq!(std::fs::read(dst_dir.join("src/v1.bin")).unwrap(), data);
        assert_eq!(std::fs::read(dst_dir.join("src/small.txt")).unwrap(), b"v1 small file");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn synthetic_benchmark_mode_over_quic() {
        let id = NodeIdentity::generate().unwrap();
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "888-999";

        let dst_dir = std::env::temp_dir().join("lanbeam_bench_unused");
        let recv_task = tokio::spawn(async move {
            let conn = rx.recv().await.unwrap();
            receive_connection(conn, &dst_dir, pin, ConflictPolicy::Overwrite, None).await
        });

        let (ep, conn) = crate::transport::connect_to_peer_with_alpn(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
            vec![crate::transport::ALPN_BENCH.to_vec()],
        )
        .await
        .unwrap();

        let (bench_res, recv_res) = tokio::join!(
            send_benchmark(&conn, 16, 4, pin, None),
            recv_task
        );
        let (bytes, _elapsed) = bench_res.unwrap();
        assert_eq!(bytes, 16 * 1024 * 1024);
        recv_res.unwrap().unwrap();
        ep.wait_idle().await;
    }

    #[tokio::test]
    async fn lanbeam_v3_multi_connection_striped_transfer() {
        let id = Arc::new(NodeIdentity::generate().unwrap());
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "456-789";

        let base = std::env::temp_dir().join("lanbeam_v3_striped_test");
        let _ = std::fs::remove_dir_all(&base);
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();

        let big: Vec<u8> = (0..(12 * 1024 * 1024))
            .map(|i| ((i * 73 + 17) % 251) as u8)
            .collect();
        std::fs::write(src_dir.join("striped.bin"), &big).unwrap();
        for i in 0..8 {
            std::fs::write(src_dir.join(format!("tiny_{i}.txt")), format!("tiny-{i}")).unwrap();
        }

        let sessions = SessionRegistry::new();
        let stripe_cfg = ReceiverStripeConfig {
            identity: id.clone(),
            cc: CongestionMode::Cubic,
        };
        let dst_clone = dst_dir.clone();
        let recv_task = tokio::spawn(async move {
            let mut completed = None;
            while let Some(conn) = rx.recv().await {
                let outcome = receive_connection_with_sessions(
                    conn,
                    &dst_clone,
                    pin,
                    ConflictPolicy::Overwrite,
                    None,
                    sessions.clone(),
                    Some(stripe_cfg.clone()),
                )
                .await?;
                if let ReceiveOutcome::Completed(m) = outcome {
                    completed = Some(m);
                    break;
                }
            }
            completed.ok_or_else(|| LanBeamError::Protocol("never completed".into()))
        });

        let manifest = build_manifest(std::slice::from_ref(&src_dir)).unwrap();
        let (ep, conn) = crate::transport::connect_to_peer_with_alpn(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
            vec![ALPN_V3.to_vec()],
        )
        .await
        .unwrap();
        assert!(negotiated_v3(&conn));

        let target = StripeTarget {
            peer_ip: Ipv4Addr::LOCALHOST,
            local_bind_ip: Some(Ipv4Addr::LOCALHOST),
            primary_port: port,
            expected_fp: Some(id.fingerprint),
            cc: CongestionMode::Cubic,
            conns: 4,
            skip_identical: false,
            safe_udp: false,
        };

        let (send_res, recv_res) = tokio::join!(
            send_batch_striped(&conn, Some(target), &manifest, pin, 8, true, None),
            recv_task
        );
        send_res.unwrap();
        recv_res.unwrap().unwrap();
        ep.wait_idle().await;
        assert_eq!(std::fs::read(dst_dir.join("src/striped.bin")).unwrap(), big);
        for i in 0..8 {
            assert_eq!(
                std::fs::read_to_string(dst_dir.join(format!("src/tiny_{i}.txt"))).unwrap(),
                format!("tiny-{i}")
            );
        }
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn quic_insufficient_space_propagates_exact_reason() {
        let id = NodeIdentity::generate().unwrap();
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "222-333";

        let base = std::env::temp_dir().join("lanbeam_reject_reason_test");
        let _ = std::fs::remove_dir_all(&base);
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();
        std::fs::write(src_dir.join("small.txt"), b"hello").unwrap();

        let mut manifest = build_manifest(std::slice::from_ref(&src_dir)).unwrap();
        manifest.total_bytes = u64::MAX / 2;

        let dst_clone = dst_dir.clone();
        let recv_task = tokio::spawn(async move {
            let conn = rx.recv().await.unwrap();
            receive_connection(conn, &dst_clone, pin, ConflictPolicy::Overwrite, None).await
        });

        let (ep, conn) = crate::transport::connect_to_peer(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
        )
        .await
        .unwrap();

        let (send_res, recv_res) = tokio::join!(
            send_batch(&conn, &manifest, pin, 2, true, None),
            recv_task
        );
        let send_err = send_res.unwrap_err().to_string();
        assert!(
            send_err.contains("Insufficient disk space"),
            "expected explicit disk space rejection, got: {send_err}"
        );
        assert!(matches!(recv_res.unwrap(), Err(LanBeamError::InsufficientSpace { .. })));
        ep.wait_idle().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn pooled_chunk_buf_returns_buffer_on_drop() {
        let pool = Arc::new(BufferPool::new());
        {
            let mut v = pool.acquire(1024);
            v[0] = 0xAA;
            let bytes = Bytes::from_owner(PooledChunkBuf {
                buf: v,
                len: 512,
                pool: pool.clone(),
            });
            assert_eq!(bytes.len(), 512);
            assert_eq!(bytes[0], 0xAA);
            assert_eq!(pool.buffers.lock().unwrap().len(), 0);
        }
        assert_eq!(pool.buffers.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn lanbeam_v4_transfer_and_seq_reorder_consistency() {
        let id = Arc::new(NodeIdentity::generate().unwrap());
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "135-246";

        let base = std::env::temp_dir().join("lanbeam_v4_reorder_test");
        let _ = std::fs::remove_dir_all(&base);
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();

        let big: Vec<u8> = (0..(18 * 1024 * 1024))
            .map(|i| ((i * 59 + 11) % 251) as u8)
            .collect();
        std::fs::write(src_dir.join("seq18.bin"), &big).unwrap();
        for i in 0..200 {
            std::fs::write(src_dir.join(format!("m_{i}.txt")), format!("multi-{i}")).unwrap();
        }

        let sessions = SessionRegistry::new();
        let stripe_cfg = ReceiverStripeConfig {
            identity: id.clone(),
            cc: CongestionMode::Cubic,
        };
        let dst_clone = dst_dir.clone();
        let recv_task = tokio::spawn(async move {
            let mut completed = None;
            while let Some(conn) = rx.recv().await {
                let outcome = receive_connection_with_sessions(
                    conn,
                    &dst_clone,
                    pin,
                    ConflictPolicy::Overwrite,
                    None,
                    sessions.clone(),
                    Some(stripe_cfg.clone()),
                )
                .await?;
                if let ReceiveOutcome::Completed(m) = outcome {
                    completed = Some(m);
                    break;
                }
            }
            completed.ok_or_else(|| LanBeamError::Protocol("never completed".into()))
        });

        let manifest = build_manifest(std::slice::from_ref(&src_dir)).unwrap();
        let (ep, conn) = crate::transport::connect_to_peer_with_alpn(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
            vec![ALPN_V4.to_vec()],
        )
        .await
        .unwrap();
        assert!(negotiated_v4(&conn));

        let target = StripeTarget {
            peer_ip: Ipv4Addr::LOCALHOST,
            local_bind_ip: Some(Ipv4Addr::LOCALHOST),
            primary_port: port,
            expected_fp: Some(id.fingerprint),
            cc: CongestionMode::Cubic,
            conns: 6,
            skip_identical: false,
            safe_udp: false,
        };

        let (send_res, recv_res) = tokio::join!(
            send_batch_striped(&conn, Some(target), &manifest, pin, 12, true, None),
            recv_task
        );
        send_res.unwrap();
        recv_res.unwrap().unwrap();
        ep.wait_idle().await;
        assert_eq!(std::fs::read(dst_dir.join("src/seq18.bin")).unwrap(), big);
        for i in 0..200 {
            assert_eq!(
                std::fs::read_to_string(dst_dir.join(format!("src/m_{i}.txt"))).unwrap(),
                format!("multi-{i}")
            );
        }
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn lanbeam_v5_skip_identical_resume_avoids_duplicate_renames() {
        let id = Arc::new(NodeIdentity::generate().unwrap());
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "246-810";

        let base = std::env::temp_dir().join("lanbeam_v5_skip_identical_test");
        let _ = std::fs::remove_dir_all(&base);
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();

        let big: Vec<u8> = (0..(5 * 1024 * 1024))
            .map(|i| ((i * 31 + 7) % 251) as u8)
            .collect();
        std::fs::write(src_dir.join("existing.bin"), &big).unwrap();
        std::fs::write(src_dir.join("new_only.bin"), b"brand-new-payload").unwrap();

        // First transfer writes existing.bin only under Rename policy
        let first_manifest =
            build_manifest(std::slice::from_ref(&src_dir.join("existing.bin"))).unwrap();
        let sessions1 = SessionRegistry::new();
        let stripe_cfg = ReceiverStripeConfig {
            identity: id.clone(),
            cc: CongestionMode::Cubic,
        };
        let dst1 = dst_dir.clone();
        let sc1 = stripe_cfg.clone();
        let recv1 = tokio::spawn(async move {
            while let Some(conn) = rx.recv().await {
                let outcome = receive_connection_with_sessions(
                    conn,
                    &dst1,
                    pin,
                    ConflictPolicy::Rename,
                    None,
                    sessions1.clone(),
                    Some(sc1.clone()),
                )
                .await
                .unwrap();
                if matches!(outcome, ReceiveOutcome::Completed(_)) {
                    break;
                }
            }
            rx
        });
        let (ep1, conn1) = crate::transport::connect_to_peer(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
        )
        .await
        .unwrap();
        assert!(negotiated_v5(&conn1));
        send_batch_striped(
            &conn1,
            Some(StripeTarget {
                peer_ip: Ipv4Addr::LOCALHOST,
                local_bind_ip: Some(Ipv4Addr::LOCALHOST),
                primary_port: port,
                expected_fp: Some(id.fingerprint),
                cc: CongestionMode::Cubic,
                conns: 2,
                skip_identical: true,
                safe_udp: false,
            }),
            &first_manifest,
            pin,
            4,
            true,
            None,
        )
        .await
        .unwrap();
        ep1.wait_idle().await;
        let mut rx = recv1.await.unwrap();

        // Now send the whole folder with existing.bin already present (inside dst_dir/src vs root: copy to dst_dir/src too? Wait: first was existing.bin at dst_dir/existing.bin; let's verify both or check dst_dir/src).
        // Put identical existing.bin at dst_dir/src/existing.bin via src_dir manifest so paths match!
        let _ = std::fs::remove_dir_all(&dst_dir);
        std::fs::create_dir_all(dst_dir.join("src")).unwrap();
        std::fs::copy(src_dir.join("existing.bin"), dst_dir.join("src/existing.bin")).unwrap();
        let mtime = std::fs::metadata(src_dir.join("existing.bin"))
            .unwrap()
            .modified()
            .unwrap();
        std::fs::File::options()
            .write(true)
            .open(dst_dir.join("src/existing.bin"))
            .unwrap()
            .set_modified(mtime)
            .unwrap();

        let full_manifest = build_manifest(std::slice::from_ref(&src_dir)).unwrap();
        let sessions2 = SessionRegistry::new();
        let dst2 = dst_dir.clone();
        let recv2 = tokio::spawn(async move {
            while let Some(conn) = rx.recv().await {
                let outcome = receive_connection_with_sessions(
                    conn,
                    &dst2,
                    pin,
                    ConflictPolicy::Rename,
                    None,
                    sessions2.clone(),
                    Some(stripe_cfg.clone()),
                )
                .await
                .unwrap();
                if matches!(outcome, ReceiveOutcome::Completed(_)) {
                    break;
                }
            }
        });
        let (ep2, conn2) = crate::transport::connect_to_peer(
            Ipv4Addr::LOCALHOST,
            port,
            Some(Ipv4Addr::LOCALHOST),
            Some(id.fingerprint),
            CongestionMode::Cubic,
        )
        .await
        .unwrap();
        assert!(negotiated_v5(&conn2));
        send_batch_striped(
            &conn2,
            Some(StripeTarget {
                peer_ip: Ipv4Addr::LOCALHOST,
                local_bind_ip: Some(Ipv4Addr::LOCALHOST),
                primary_port: port,
                expected_fp: Some(id.fingerprint),
                cc: CongestionMode::Cubic,
                conns: 2,
                skip_identical: true,
                safe_udp: false,
            }),
            &full_manifest,
            pin,
            4,
            true,
            None,
        )
        .await
        .unwrap();
        ep2.wait_idle().await;
        recv2.await.unwrap();

        assert!(dst_dir.join("src/existing.bin").exists());
        assert!(!dst_dir.join("src/existing (1).bin").exists());
        assert_eq!(
            std::fs::read(dst_dir.join("src/new_only.bin")).unwrap(),
            b"brand-new-payload"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn safe_udp_transport_connects_and_transfers_without_gso() {
        let id = Arc::new(NodeIdentity::generate().unwrap());
        let (port, mut rx) = start_quic_servers(&id, 0, CongestionMode::Cubic).unwrap();
        let pin = "314-159";

        let base = std::env::temp_dir().join("lanbeam_safe_udp_test");
        let _ = std::fs::remove_dir_all(&base);
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        std::fs::create_dir_all(&src_dir).unwrap();
        std::fs::create_dir_all(&dst_dir).unwrap();

        let payload: Vec<u8> = (0..(2 * 1024 * 1024))
            .map(|i| ((i * 23 + 3) % 251) as u8)
            .collect();
        std::fs::write(src_dir.join("safe.bin"), &payload).unwrap();

        let dst_c = dst_dir.clone();
        let recv_task = tokio::spawn(async move {
            let conn = rx.recv().await.unwrap();
            receive_connection(conn, &dst_c, pin, ConflictPolicy::Overwrite, None).await
        });

        let manifest = build_manifest(&[src_dir.join("safe.bin")]).unwrap();
        let (chosen, ep, conn) = crate::transport::connect_with_options_fallback(
            &[(Ipv4Addr::LOCALHOST, Some(Ipv4Addr::LOCALHOST))],
            port,
            Some(id.fingerprint),
            CongestionMode::Cubic,
            true,
        )
        .await
        .unwrap();
        assert_eq!(chosen, Ipv4Addr::LOCALHOST);
        send_batch_striped(
            &conn,
            Some(StripeTarget {
                peer_ip: chosen,
                local_bind_ip: Some(Ipv4Addr::LOCALHOST),
                primary_port: port,
                expected_fp: Some(id.fingerprint),
                cc: CongestionMode::Cubic,
                conns: 1,
                skip_identical: true,
                safe_udp: true,
            }),
            &manifest,
            pin,
            4,
            true,
            None,
        )
        .await
        .unwrap();
        ep.wait_idle().await;
        recv_task.await.unwrap().unwrap();
        assert_eq!(std::fs::read(dst_dir.join("safe.bin")).unwrap(), payload);
        let _ = std::fs::remove_dir_all(&base);
    }
}
