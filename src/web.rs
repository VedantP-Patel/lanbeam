use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path, Query, Request, State, WebSocketUpgrade};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use bytes::Bytes;
use futures_util::TryStreamExt;
use qrcode::QrCode;
use qrcode::render::svg;
use rayon::prelude::*;
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, broadcast, mpsc};
use tokio_util::io::StreamReader;

use crate::discovery::{LocalNicInfo, PeerRegistry, list_active_ipv4_nics, local_hostname};
use crate::error::LanBeamError;
use crate::manifest::{ConflictPolicy, build_manifest, sanitize_rel_path};
use crate::transfer::{
    StripeTarget, TransferProgress, resolve_conflict_path, send_batch_striped,
    send_benchmark_striped,
};
use crate::transport::{
    ALPN_BENCH, ALPN_BENCH_V2, CongestionMode, connect_with_alpn_fallback,
    connect_with_options_fallback,
};
use crate::win_sys::{
    apply_mtime_on_handle, check_disk_limits, disk_status, preallocate_file_clusters,
    rename_with_retry, save_saved_out_dir, to_extended_path,
};

#[derive(RustEmbed)]
#[folder = "ui/"]
struct UiAssets;

#[derive(Clone)]
pub struct WebState {
    pub out_dir: Arc<RwLock<PathBuf>>,
    pub persist_out_dir: bool,
    pub web_port: u16,
    pub quic_port: u16,
    pub pin: String,
    pub registry: PeerRegistry,
    pub progress_tx: broadcast::Sender<TransferProgress>,
    pub snippets: Arc<RwLock<Vec<String>>>,
}

#[derive(Serialize)]
struct NodeInfoResponse {
    web_port: u16,
    quic_port: u16,
    hostname: String,
    pin: Option<String>,
    is_loopback_client: bool,
    out_dir: Option<String>,
    available_bytes: u64,
    is_fat32: bool,
    nics: Vec<LocalNicInfo>,
}

#[derive(Serialize)]
struct PeerUiEntry {
    #[serde(flatten)]
    peer: crate::discovery::DiscoveredPeer,
    is_self_host: bool,
}

#[derive(Deserialize)]
struct ZipQuery {
    prefix: Option<String>,
}

#[derive(Deserialize)]
struct PickPathRequest {
    kind: String,
}

#[derive(Serialize)]
struct PickPathResponse {
    path: Option<String>,
}

#[derive(Deserialize)]
struct SetOutDirRequest {
    path: String,
}

#[derive(Serialize)]
struct SetOutDirResponse {
    out_dir: String,
    available_bytes: u64,
    is_fat32: bool,
}

#[derive(Deserialize)]
struct PreflightFileEntry {
    rel_path: String,
    size: u64,
    #[serde(default)]
    mtime_secs: i64,
}

#[derive(Deserialize)]
struct PreflightUploadRequest {
    total_bytes: u64,
    max_single_file: u64,
    #[serde(default)]
    files: Vec<PreflightFileEntry>,
    #[serde(default)]
    skip_identical: bool,
}

#[derive(Serialize)]
struct PreflightUploadResponse {
    ok: bool,
    available_bytes: u64,
    is_fat32: bool,
    skip_paths: Vec<String>,
}

#[derive(Serialize)]
struct UploadBundleResponse {
    files: usize,
    bytes: u64,
}

#[derive(Deserialize)]
struct BenchPeerRequest {
    peer_id: String,
    pin: String,
    mb: Option<u64>,
    conns: Option<usize>,
}

#[derive(Serialize)]
struct BenchPeerResponse {
    bytes: u64,
    secs: f64,
    mbps: f64,
    gbps: f64,
}

#[derive(Serialize)]
struct SharedFileEntry {
    name: String,
    size: u64,
}

#[derive(Deserialize)]
struct SnippetRequest {
    text: String,
}

#[derive(Deserialize)]
struct SendPeerRequest {
    peer_id: String,
    path: String,
    pin: String,
    #[serde(default)]
    skip_identical: Option<bool>,
    #[serde(default)]
    safe_udp: Option<bool>,
}

/// Binds an available HTTP port, scanning `preferred..preferred+20` and falling back to `0`.
pub async fn bind_web_listener(preferred: u16) -> io::Result<(TcpListener, u16)> {
    for port in preferred..preferred.saturating_add(20) {
        let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port));
        if let Ok(listener) = TcpListener::bind(addr).await {
            let actual = listener.local_addr()?.port();
            return Ok((listener, actual));
        }
    }
    let listener = TcpListener::bind(SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))).await?;
    let actual = listener.local_addr()?.port();
    Ok((listener, actual))
}

pub fn build_router(state: WebState) -> Router {
    let upload_cors_routes = Router::new()
        .route("/api/info", get(api_info))
        .route("/api/preflight-upload", post(api_preflight_upload))
        .route(
            "/api/upload-raw",
            put(api_upload_raw).layer(DefaultBodyLimit::disable()),
        )
        .route(
            "/api/upload-bundle",
            put(api_upload_bundle).layer(DefaultBodyLimit::max(64 * 1024 * 1024)),
        )
        .layer(axum::middleware::from_fn(pna_upload_cors_middleware));

    Router::new()
        .route("/", get(serve_index))
        .route("/styles.css", get(serve_css))
        .route("/app.js", get(serve_js))
        .route("/api/qr", get(api_qr))
        .route("/api/peers", get(api_peers))
        .route("/api/files", get(api_list_files))
        .route("/api/files/{*name}", get(api_download_file).delete(api_delete_file))
        .route("/api/download-zip", get(api_download_zip))
        .route("/api/snippets", get(api_get_snippets).post(api_post_snippet))
        .route("/api/open-folder", post(api_open_folder))
        .route("/api/pick-path", post(api_pick_path))
        .route("/api/set-out-dir", post(api_set_out_dir))
        .route("/api/send-peer", post(api_send_peer))
        .route("/api/bench-peer", post(api_bench_peer))
        .route("/download/lanbeam.exe", get(api_download_self))
        .route("/ws", get(api_ws))
        .merge(upload_cors_routes)
        .with_state(state)
}

async fn pna_upload_cors_middleware(req: Request, next: axum::middleware::Next) -> Response {
    let mut resp = if req.method() == Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(req).await
    };
    let headers = resp.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, PUT, OPTIONS"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Content-Type, X-Rel-Path, X-Mtime-Secs"),
    );
    headers.insert(
        header::HeaderName::from_static("access-control-allow-private-network"),
        HeaderValue::from_static("true"),
    );
    resp
}

async fn serve_index() -> impl IntoResponse {
    serve_asset("index.html", "text/html; charset=utf-8")
}

async fn serve_css() -> impl IntoResponse {
    serve_asset("styles.css", "text/css; charset=utf-8")
}

async fn serve_js() -> impl IntoResponse {
    serve_asset("app.js", "application/javascript; charset=utf-8")
}

fn serve_asset(name: &str, content_type: &str) -> Response {
    match UiAssets::get(name) {
        Some(file) => (
            [(header::CONTENT_TYPE, content_type.to_string())],
            file.data.into_owned(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

fn format_display_path(path: &std::path::Path) -> String {
    let abs = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let s = abs.to_string_lossy();
    s.strip_prefix(r"\\?\").unwrap_or(&s).to_string()
}

async fn api_info(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(st): State<WebState>,
) -> Json<NodeInfoResponse> {
    let is_loopback = addr.ip().is_loopback();
    let out_dir = st.out_dir.read().await.clone();
    let (avail, fat32, display_dir) = tokio::task::spawn_blocking(move || {
        let (avail, fat32) = disk_status(&out_dir).unwrap_or((0, false));
        let display = is_loopback.then(|| format_display_path(&out_dir));
        (avail, fat32, display)
    })
    .await
    .unwrap_or((0, false, None));

    Json(NodeInfoResponse {
        web_port: st.web_port,
        quic_port: st.quic_port,
        hostname: local_hostname(),
        pin: is_loopback.then(|| st.pin.clone()),
        is_loopback_client: is_loopback,
        out_dir: display_dir,
        available_bytes: avail,
        is_fat32: fat32,
        nics: list_active_ipv4_nics(),
    })
}

async fn api_qr(State(st): State<WebState>) -> impl IntoResponse {
    let nics = list_active_ipv4_nics();
    // Prefer LAN/Wi-Fi IP for phone QR scanning; fall back to Direct Ethernet if only link-local exists
    let preferred_ip = nics
        .iter()
        .find(|n| !n.is_link_local)
        .or_else(|| nics.first())
        .map(|n| n.ip)
        .unwrap_or(Ipv4Addr::LOCALHOST);
    let url = format!("http://{preferred_ip}:{}", st.web_port);
    let svg_str = QrCode::new(url.as_bytes())
        .map(|code| {
            code.render::<svg::Color>()
                .min_dimensions(120, 120)
                .dark_color(svg::Color("#000000"))
                .light_color(svg::Color("#ffffff"))
                .build()
        })
        .unwrap_or_default();
    ([(header::CONTENT_TYPE, "image/svg+xml")], svg_str)
}

async fn api_peers(State(st): State<WebState>) -> Json<Vec<PeerUiEntry>> {
    let my_host = local_hostname();
    let local_nics = list_active_ipv4_nics();
    let list = st
        .registry
        .list_active()
        .await
        .into_iter()
        .map(|peer| {
            let is_self_host = peer.is_self_host(&my_host, &local_nics);
            PeerUiEntry { peer, is_self_host }
        })
        .collect();
    Json(list)
}

async fn api_list_files(State(st): State<WebState>) -> Json<Vec<SharedFileEntry>> {
    let out_dir = st.out_dir.read().await.clone();
    let entries = tokio::task::spawn_blocking(move || {
        let mut entries = Vec::new();
        let walker = ignore::WalkBuilder::new(&out_dir)
            .hidden(false)
            .git_ignore(false)
            .git_global(false)
            .git_exclude(false)
            .ignore(false)
            .follow_links(false)
            .build();

        for dent in walker.flatten() {
            let Some(ft) = dent.file_type() else {
                continue;
            };
            if !ft.is_file() {
                continue;
            }
            let rel = dent
                .path()
                .strip_prefix(&out_dir)
                .unwrap_or(dent.path())
                .to_string_lossy()
                .replace('\\', "/");
            if rel.ends_with(".lanbeam.part") || rel.ends_with(".lanbeam.state") {
                continue;
            }
            if let Ok(meta) = dent.metadata() {
                entries.push(SharedFileEntry {
                    name: rel,
                    size: meta.len(),
                });
            }
        }
        entries
    })
    .await
    .unwrap_or_default();
    Json(entries)
}

async fn api_download_file(
    State(st): State<WebState>,
    Path(name): Path<String>,
) -> Result<Response, StatusCode> {
    let safe = sanitize_rel_path(&name).map_err(|_| StatusCode::BAD_REQUEST)?;
    let out_dir = st.out_dir.read().await.clone();
    let full = to_extended_path(&out_dir.join(&safe));
    let file = tokio::fs::File::open(&full)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    let basename = safe
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "download.bin".to_string());
    let ascii_fallback: String = basename
        .chars()
        .map(|c| if c.is_ascii() && c != '"' && c != '\\' { c } else { '_' })
        .collect();
    let utf8_encoded = percent_encode_utf8(&basename);
    let stream = tokio_util::io::ReaderStream::new(file);
    let body = Body::from_stream(stream);
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{ascii_fallback}\"; filename*=UTF-8''{utf8_encoded}"),
            ),
        ],
        body,
    )
        .into_response())
}

async fn api_delete_file(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(st): State<WebState>,
    Path(name): Path<String>,
) -> StatusCode {
    if !addr.ip().is_loopback() {
        return StatusCode::FORBIDDEN;
    }
    let Ok(safe) = sanitize_rel_path(&name) else {
        return StatusCode::BAD_REQUEST;
    };
    let out_dir = st.out_dir.read().await.clone();
    let full = to_extended_path(&out_dir.join(safe));
    match tokio::fs::remove_file(full).await {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(_) => StatusCode::NOT_FOUND,
    }
}

async fn api_download_zip(
    State(st): State<WebState>,
    Query(query): Query<ZipQuery>,
) -> Result<Response, StatusCode> {
    let prefix = query
        .prefix
        .as_deref()
        .map(|p| p.trim().trim_matches('/').replace('\\', "/"))
        .unwrap_or_default();
    let out_dir = st.out_dir.read().await.clone();

    let files = tokio::task::spawn_blocking(move || {
        let mut collected: Vec<(String, PathBuf, u64)> = Vec::new();
        let walker = ignore::WalkBuilder::new(&out_dir)
            .hidden(false)
            .git_ignore(false)
            .git_global(false)
            .git_exclude(false)
            .ignore(false)
            .follow_links(false)
            .build();
        for dent in walker.flatten() {
            if !dent.file_type().is_some_and(|ft| ft.is_file()) {
                continue;
            }
            let rel = dent
                .path()
                .strip_prefix(&out_dir)
                .unwrap_or(dent.path())
                .to_string_lossy()
                .replace('\\', "/");
            if rel.ends_with(".lanbeam.part") || rel.ends_with(".lanbeam.state") {
                continue;
            }
            if !prefix.is_empty() && !rel.starts_with(&prefix) {
                continue;
            }
            if let Ok(meta) = dent.metadata() {
                collected.push((rel, dent.path().to_path_buf(), meta.len()));
            }
        }
        collected.sort_by(|a, b| a.0.cmp(&b.0));
        collected
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let (tx, rx) = mpsc::channel::<std::result::Result<Bytes, io::Error>>(8);
    tokio::spawn(async move {
        if let Err(e) = stream_store_zip(files, tx.clone()).await {
            let _ = tx.send(Err(e)).await;
        }
    });

    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Ok((
        [
            (header::CONTENT_TYPE, "application/zip".to_string()),
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"lanbeam-files.zip\"".to_string(),
            ),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}

struct ZipCdEntry {
    name: Vec<u8>,
    crc32: u32,
    size: u64,
    offset: u64,
}

fn build_zip_lfh(name: &[u8], zip64_dd: bool) -> Vec<u8> {
    let ver_needed: u16 = if zip64_dd { 45 } else { 20 };
    let mut lfh = Vec::with_capacity(30 + name.len());
    lfh.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
    lfh.extend_from_slice(&ver_needed.to_le_bytes());
    lfh.extend_from_slice(&0x0808u16.to_le_bytes()); // UTF-8 + Data Descriptor
    lfh.extend_from_slice(&0u16.to_le_bytes()); // STORE
    lfh.extend_from_slice(&0u32.to_le_bytes());
    lfh.extend_from_slice(&0u32.to_le_bytes());
    lfh.extend_from_slice(&0u32.to_le_bytes());
    lfh.extend_from_slice(&0u32.to_le_bytes());
    lfh.extend_from_slice(&(name.len() as u16).to_le_bytes());
    lfh.extend_from_slice(&0u16.to_le_bytes());
    lfh.extend_from_slice(name);
    lfh
}

fn build_zip_dd(crc: u32, size: u64, zip64_dd: bool) -> Vec<u8> {
    if zip64_dd {
        let mut dd = Vec::with_capacity(24);
        dd.extend_from_slice(&0x0807_4b50u32.to_le_bytes());
        dd.extend_from_slice(&crc.to_le_bytes());
        dd.extend_from_slice(&size.to_le_bytes());
        dd.extend_from_slice(&size.to_le_bytes());
        dd
    } else {
        let mut dd = Vec::with_capacity(16);
        dd.extend_from_slice(&0x0807_4b50u32.to_le_bytes());
        dd.extend_from_slice(&crc.to_le_bytes());
        dd.extend_from_slice(&(size as u32).to_le_bytes());
        dd.extend_from_slice(&(size as u32).to_le_bytes());
        dd
    }
}

fn build_zip_central_directory_and_eocd(cd: &[ZipCdEntry], cd_offset: u64) -> Vec<u8> {
    let mut out = Vec::new();
    let mut any_zip64 = false;

    for entry in cd {
        let need_size64 = entry.size >= u32::MAX as u64;
        let need_off64 = entry.offset >= u32::MAX as u64;
        let mut extra = Vec::new();
        if need_size64 || need_off64 {
            any_zip64 = true;
            let payload_len = (if need_size64 { 16u16 } else { 0 })
                + (if need_off64 { 8u16 } else { 0 });
            extra.extend_from_slice(&0x0001u16.to_le_bytes());
            extra.extend_from_slice(&payload_len.to_le_bytes());
            if need_size64 {
                extra.extend_from_slice(&entry.size.to_le_bytes());
                extra.extend_from_slice(&entry.size.to_le_bytes());
            }
            if need_off64 {
                extra.extend_from_slice(&entry.offset.to_le_bytes());
            }
        }
        let ver_needed: u16 = if !extra.is_empty() { 45 } else { 20 };
        let size32 = if need_size64 { u32::MAX } else { entry.size as u32 };
        let off32 = if need_off64 { u32::MAX } else { entry.offset as u32 };

        out.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
        out.extend_from_slice(&45u16.to_le_bytes()); // version made by (ZIP64 capable)
        out.extend_from_slice(&ver_needed.to_le_bytes());
        out.extend_from_slice(&0x0808u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // STORE
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&entry.crc32.to_le_bytes());
        out.extend_from_slice(&size32.to_le_bytes());
        out.extend_from_slice(&size32.to_le_bytes());
        out.extend_from_slice(&(entry.name.len() as u16).to_le_bytes());
        out.extend_from_slice(&(extra.len() as u16).to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&off32.to_le_bytes());
        out.extend_from_slice(&entry.name);
        out.extend_from_slice(&extra);
    }

    let cd_size = out.len() as u64;
    let total_entries = cd.len() as u64;
    if any_zip64
        || cd_offset >= u32::MAX as u64
        || cd_size >= u32::MAX as u64
        || total_entries >= u16::MAX as u64
    {
        let zip64_eocd_offset = cd_offset + cd_size;
        // ZIP64 End of Central Directory Record (56 bytes total; 44 bytes fixed remaining size)
        out.extend_from_slice(&0x0606_4b50u32.to_le_bytes());
        out.extend_from_slice(&44u64.to_le_bytes());
        out.extend_from_slice(&45u16.to_le_bytes());
        out.extend_from_slice(&45u16.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&total_entries.to_le_bytes());
        out.extend_from_slice(&total_entries.to_le_bytes());
        out.extend_from_slice(&cd_size.to_le_bytes());
        out.extend_from_slice(&cd_offset.to_le_bytes());

        // ZIP64 End of Central Directory Locator
        out.extend_from_slice(&0x0706_4b50u32.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&zip64_eocd_offset.to_le_bytes());
        out.extend_from_slice(&1u32.to_le_bytes());
    }

    let count16 = total_entries.min(u16::MAX as u64) as u16;
    let cd_size32 = cd_size.min(u32::MAX as u64) as u32;
    let cd_off32 = cd_offset.min(u32::MAX as u64) as u32;
    out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&count16.to_le_bytes());
    out.extend_from_slice(&count16.to_le_bytes());
    out.extend_from_slice(&cd_size32.to_le_bytes());
    out.extend_from_slice(&cd_off32.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out
}

async fn stream_store_zip(
    files: Vec<(String, PathBuf, u64)>,
    tx: mpsc::Sender<std::result::Result<Bytes, io::Error>>,
) -> io::Result<()> {
    let mut offset: u64 = 0;
    let mut cd: Vec<ZipCdEntry> = Vec::with_capacity(files.len());
    let mut read_buf = vec![0u8; 64 * 1024];

    for (rel_name, path, expected_size) in files {
        let Ok(mut file) = tokio::fs::File::open(to_extended_path(&path)).await else {
            continue;
        };
        let actual_size = file.metadata().await.map(|m| m.len()).unwrap_or(expected_size);
        let zip64_dd = actual_size >= u32::MAX as u64;
        let local_offset = offset;
        let name_bytes = rel_name.into_bytes();
        if name_bytes.len() > u16::MAX as usize {
            continue;
        }

        let lfh = build_zip_lfh(&name_bytes, zip64_dd);
        offset += lfh.len() as u64;
        if tx.send(Ok(Bytes::from(lfh))).await.is_err() {
            return Ok(());
        }

        let mut hasher = crc32fast::Hasher::new();
        let mut streamed: u64 = 0;
        loop {
            let n = file.read(&mut read_buf).await?;
            if n == 0 {
                break;
            }
            let take = n.min((actual_size - streamed) as usize);
            if take == 0 {
                break;
            }
            hasher.update(&read_buf[..take]);
            streamed += take as u64;
            offset += take as u64;
            if tx
                .send(Ok(Bytes::copy_from_slice(&read_buf[..take])))
                .await
                .is_err()
            {
                return Ok(());
            }
        }
        let crc = hasher.finalize();

        let dd = build_zip_dd(crc, streamed, zip64_dd);
        offset += dd.len() as u64;
        if tx.send(Ok(Bytes::from(dd))).await.is_err() {
            return Ok(());
        }

        cd.push(ZipCdEntry {
            name: name_bytes,
            crc32: crc,
            size: streamed,
            offset: local_offset,
        });
    }

    let cd_bytes = build_zip_central_directory_and_eocd(&cd, offset);
    let _ = tx.send(Ok(Bytes::from(cd_bytes))).await;
    Ok(())
}

async fn api_download_self() -> Result<Response, StatusCode> {
    let exe_path = std::env::current_exe().map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let file = tokio::fs::File::open(exe_path)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let stream = tokio_util::io::ReaderStream::new(file);
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_string()),
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"lanbeam.exe\"".to_string(),
            ),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}

fn disk_limit_http_error(err: LanBeamError) -> (StatusCode, String) {
    match err {
        LanBeamError::InsufficientSpace { .. } | LanBeamError::Fat32LimitExceeded { .. } => {
            (StatusCode::INSUFFICIENT_STORAGE, err.to_string())
        }
        other => (StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
    }
}

async fn api_preflight_upload(
    State(st): State<WebState>,
    Json(req): Json<PreflightUploadRequest>,
) -> Result<Json<PreflightUploadResponse>, (StatusCode, String)> {
    let out_dir = st.out_dir.read().await.clone();
    let (avail, fat32, skip_paths) = tokio::task::spawn_blocking(
        move || -> crate::error::Result<(u64, bool, Vec<String>)> {
            let mut skip_paths = Vec::new();
            let mut skipped_bytes = 0u64;
            let mut max_needed_single = if req.files.is_empty() {
                req.max_single_file
            } else {
                0
            };

            for f in &req.files {
                let mut is_identical = false;
                if req.skip_identical
                    && f.mtime_secs > 0
                    && let Ok(safe_rel) = sanitize_rel_path(&f.rel_path)
                    && let Ok(meta) = std::fs::metadata(to_extended_path(&out_dir.join(&safe_rel)))
                    && meta.is_file()
                    && meta.len() == f.size
                    && let Ok(mod_time) = meta.modified()
                    && let Ok(dur) = mod_time.duration_since(std::time::UNIX_EPOCH)
                    && dur.as_secs().abs_diff(f.mtime_secs as u64) <= 2
                {
                    is_identical = true;
                }
                if is_identical {
                    skip_paths.push(f.rel_path.clone());
                    skipped_bytes = skipped_bytes.saturating_add(f.size);
                } else if f.size > max_needed_single {
                    max_needed_single = f.size;
                }
            }

            let remaining_needed = req.total_bytes.saturating_sub(skipped_bytes);
            check_disk_limits(&out_dir, remaining_needed, max_needed_single)?;
            let (avail, fat32) = disk_status(&out_dir)?;
            Ok((avail, fat32, skip_paths))
        },
    )
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
    .map_err(disk_limit_http_error)?;

    Ok(Json(PreflightUploadResponse {
        ok: true,
        available_bytes: avail,
        is_fat32: fat32,
        skip_paths,
    }))
}

async fn api_set_out_dir(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(st): State<WebState>,
    Json(req): Json<SetOutDirRequest>,
) -> Result<Json<SetOutDirResponse>, (StatusCode, String)> {
    if !addr.ip().is_loopback() {
        return Err((
            StatusCode::FORBIDDEN,
            "Changing the receive folder is only allowed from this host PC".to_string(),
        ));
    }
    let trimmed = req.path.trim();
    if trimmed.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "Folder path cannot be empty".to_string()));
    }
    let candidate = PathBuf::from(trimmed);
    let persist = st.persist_out_dir;
    let cand_c = candidate.clone();
    let (display_dir, avail, fat32) = tokio::task::spawn_blocking(move || -> io::Result<(String, u64, bool)> {
        std::fs::create_dir_all(to_extended_path(&cand_c))?;
        let probe_meta = std::fs::metadata(to_extended_path(&cand_c))?;
        if !probe_meta.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Path is not a directory",
            ));
        }
        let probe_file = to_extended_path(&cand_c.join(".lanbeam.writecheck"));
        std::fs::write(&probe_file, b"ok")?;
        let _ = std::fs::remove_file(&probe_file);
        let (avail, fat32) = disk_status(&cand_c)?;
        if persist {
            let _ = save_saved_out_dir(&cand_c);
        }
        Ok((format_display_path(&cand_c), avail, fat32))
    })
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
    .map_err(|e| (StatusCode::BAD_REQUEST, format!("Invalid folder path: {e}")))?;

    *st.out_dir.write().await = candidate;
    Ok(Json(SetOutDirResponse {
        out_dir: display_dir,
        available_bytes: avail,
        is_fat32: fat32,
    }))
}

/// Removes an unfinished `.lanbeam.part` file if an upload handler future is cancelled/dropped mid-stream.
struct PartFileCleanupGuard {
    path: Option<PathBuf>,
}

impl PartFileCleanupGuard {
    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for PartFileCleanupGuard {
    fn drop(&mut self) {
        if let Some(p) = self.path.take() {
            let _ = std::fs::remove_file(to_extended_path(&p));
        }
    }
}

async fn api_upload_raw(
    State(st): State<WebState>,
    headers: HeaderMap,
    request: Request,
) -> Result<StatusCode, (StatusCode, String)> {
    let raw_rel = headers
        .get("x-rel-path")
        .and_then(|v| v.to_str().ok())
        .map(percent_decode)
        .unwrap_or_else(|| "upload.bin".to_string());
    let mtime_secs = headers
        .get("x-mtime-secs")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0);

    let safe_rel =
        sanitize_rel_path(&raw_rel).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let out_dir = st.out_dir.read().await.clone();
    let content_len_opt = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());

    if let Some(content_len) = content_len_opt {
        let out_c = out_dir.clone();
        tokio::task::spawn_blocking(move || check_disk_limits(&out_c, content_len, content_len))
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
            .map_err(disk_limit_http_error)?;
    }

    let mut skip = std::collections::HashSet::new();
    let final_path = resolve_conflict_path(
        &out_dir.join(&safe_rel),
        ConflictPolicy::Rename,
        &mut skip,
        0,
    )
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    if let Some(parent) = final_path.parent() {
        tokio::fs::create_dir_all(to_extended_path(parent))
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    }
    let content_len_hint = content_len_opt
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(256 * 1024);
    let buf_cap = content_len_hint.clamp(8 * 1024, 1024 * 1024);

    let part_path = PathBuf::from(format!("{}.lanbeam.part", final_path.display()));
    // Guard MUST be declared BEFORE `writer` so reverse-declaration Drop closes the File handle first!
    let mut cleanup_guard = PartFileCleanupGuard {
        path: Some(part_path.clone()),
    };
    let part_for_create = part_path.clone();
    let prealloc_size = content_len_opt.unwrap_or(0);
    let std_file = tokio::task::spawn_blocking(move || -> io::Result<std::fs::File> {
        let f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(to_extended_path(&part_for_create))?;
        if prealloc_size >= 1024 * 1024 {
            let _ = preallocate_file_clusters(&f, prealloc_size);
        }
        Ok(f)
    })
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let file = tokio::fs::File::from_std(std_file);
    let mut writer = BufWriter::with_capacity(buf_cap, file);
    let started = std::time::Instant::now();

    let stream = request
        .into_body()
        .into_data_stream()
        .map_err(|e| io::Error::other(e.to_string()));
    let mut reader = StreamReader::new(stream);
    let written = tokio::io::copy(&mut reader, &mut writer)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    writer
        .flush()
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let tokio_file = writer.into_inner();
    let std_done = tokio_file.into_std().await;
    if mtime_secs > 0 {
        let _ = tokio::task::spawn_blocking(move || {
            apply_mtime_on_handle(&std_done, mtime_secs);
            drop(std_done);
        })
        .await;
    } else {
        drop(std_done);
    }

    let final_clone = final_path.clone();
    let part_clone = part_path.clone();
    tokio::task::spawn_blocking(move || rename_with_retry(&part_clone, &final_clone))
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    cleanup_guard.disarm();

    let secs = started.elapsed().as_secs_f64().max(0.001);
    let speed_mbps = (written as f64 / (1024.0 * 1024.0)) / secs;
    let _ = st.progress_tx.send(TransferProgress {
        direction: "browser-upload".into(),
        bytes_done: written,
        total_bytes: written,
        speed_mbps,
        current_file: raw_rel,
        finished: true,
        error: None,
    });

    Ok(StatusCode::OK)
}

fn reserve_bundle_path(
    target: &std::path::Path,
    reserved: &mut std::collections::HashSet<PathBuf>,
) -> PathBuf {
    let mut cand = target.to_path_buf();
    if !to_extended_path(&cand).exists() && reserved.insert(cand.clone()) {
        return cand;
    }
    let parent = target.parent().unwrap_or_else(|| std::path::Path::new("."));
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
        cand = parent.join(format!("{stem} ({idx}){ext}"));
        if !to_extended_path(&cand).exists() && reserved.insert(cand.clone()) {
            return cand;
        }
        idx += 1;
    }
}

/// Receives a packed binary batch of small `< 256 KiB` browser uploads:
/// repeated `[rel_path_len: u16 BE][rel_path UTF-8][file_len: u32 BE][file_bytes]`.
async fn api_upload_bundle(
    State(st): State<WebState>,
    body: Bytes,
) -> Result<Json<UploadBundleResponse>, (StatusCode, String)> {
    let out_dir = st.out_dir.read().await.clone();
    let started = std::time::Instant::now();
    let total_body_len = body.len() as u64;
    let out_c = out_dir.clone();
    tokio::task::spawn_blocking(move || check_disk_limits(&out_c, total_body_len, total_body_len))
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .map_err(disk_limit_http_error)?;

    let (file_count, total_written) =
        tokio::task::spawn_blocking(move || -> Result<(usize, u64), (StatusCode, String)> {
            let mut cursor = 0usize;
            let raw = body.as_ref();
            let mut entries: Vec<(PathBuf, &[u8])> = Vec::new();
            let mut reserved = std::collections::HashSet::new();
            let mut created_dirs = std::collections::HashSet::new();

            while cursor < raw.len() {
                if cursor + 2 > raw.len() {
                    return Err((StatusCode::BAD_REQUEST, "Truncated path length in bundle".into()));
                }
                let path_len =
                    u16::from_be_bytes([raw[cursor], raw[cursor + 1]]) as usize;
                cursor += 2;
                if cursor + path_len + 4 > raw.len() {
                    return Err((StatusCode::BAD_REQUEST, "Truncated header in bundle".into()));
                }
                let rel_str = std::str::from_utf8(&raw[cursor..cursor + path_len])
                    .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid UTF-8 path in bundle".into()))?;
                cursor += path_len;
                let safe_rel = sanitize_rel_path(rel_str)
                    .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
                let file_len = u32::from_be_bytes([
                    raw[cursor],
                    raw[cursor + 1],
                    raw[cursor + 2],
                    raw[cursor + 3],
                ]) as usize;
                cursor += 4;
                if cursor + file_len > raw.len() {
                    return Err((StatusCode::BAD_REQUEST, "Truncated payload in bundle".into()));
                }
                let final_path = reserve_bundle_path(&out_dir.join(&safe_rel), &mut reserved);
                if let Some(parent) = final_path.parent()
                    && created_dirs.insert(parent.to_path_buf())
                {
                    std::fs::create_dir_all(to_extended_path(parent))
                        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
                }
                entries.push((final_path, &raw[cursor..cursor + file_len]));
                cursor += file_len;
            }

            let count = entries.len();
            let total_written: u64 = entries.iter().map(|(_, d)| d.len() as u64).sum();
            entries
                .par_iter()
                .try_for_each(|(final_path, data)| {
                    std::fs::write(to_extended_path(final_path), data)
                        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
                })?;
            Ok((count, total_written))
        })
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))??;

    let secs = started.elapsed().as_secs_f64().max(0.001);
    let speed_mbps = (total_written as f64 / (1024.0 * 1024.0)) / secs;
    let _ = st.progress_tx.send(TransferProgress {
        direction: "browser-upload".into(),
        bytes_done: total_written,
        total_bytes: total_written,
        speed_mbps,
        current_file: format!("{file_count} bundled files"),
        finished: true,
        error: None,
    });

    Ok(Json(UploadBundleResponse {
        files: file_count,
        bytes: total_written,
    }))
}

async fn api_open_folder(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(st): State<WebState>,
) -> StatusCode {
    if !addr.ip().is_loopback() {
        return StatusCode::FORBIDDEN;
    }
    let out_dir = st.out_dir.read().await.clone();
    let _ = open::that(&out_dir);
    StatusCode::OK
}

async fn api_pick_path(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(req): Json<PickPathRequest>,
) -> Result<Json<PickPathResponse>, StatusCode> {
    if !addr.ip().is_loopback() {
        return Err(StatusCode::FORBIDDEN);
    }
    #[cfg(windows)]
    {
        let kind = req.kind;
        let picked = tokio::task::spawn_blocking(move || pick_windows_path(&kind))
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        Ok(Json(PickPathResponse { path: picked }))
    }
    #[cfg(not(windows))]
    {
        let _ = req;
        Err(StatusCode::NOT_IMPLEMENTED)
    }
}

#[cfg(windows)]
fn pick_windows_path(kind: &str) -> Option<String> {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    let script = if kind == "folder" {
        r#"
try {
    Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
namespace LanBeamNative {
    [ComImport, Guid("DC1C5A9C-E88A-4dde-A5A1-60F82A20AEF7")]
    internal class FileOpenDialogRCW {}
    [ComImport, Guid("42f85136-db7e-439c-85f1-e4075d135fc8"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    internal interface IFileDialog {
        [PreserveSig] int Show(IntPtr hwndOwner);
        void SetFileTypes(uint cFileTypes, IntPtr rgFilterSpec);
        void SetFileTypeIndex(uint iFileType);
        void GetFileTypeIndex(out uint piFileType);
        void Advise(IntPtr pfde, out uint pdwCookie);
        void Unadvise(uint dwCookie);
        void SetOptions(uint fos);
        void GetOptions(out uint pfos);
        void SetDefaultFolder(IShellItem psi);
        void SetFolder(IShellItem psi);
        void GetFolder(out IShellItem ppsi);
        void GetCurrentSelection(out IShellItem ppsi);
        void SetFileName([MarshalAs(UnmanagedType.LPWStr)] string pszName);
        void GetFileName([MarshalAs(UnmanagedType.LPWStr)] out string pszName);
        void SetTitle([MarshalAs(UnmanagedType.LPWStr)] string pszTitle);
        void SetOkButtonLabel([MarshalAs(UnmanagedType.LPWStr)] string pszText);
        void SetFileNameLabel([MarshalAs(UnmanagedType.LPWStr)] string pszLabel);
        void GetResult(out IShellItem ppsi);
        void AddPlace(IShellItem psi, int alignment);
        void SetDefaultExtension([MarshalAs(UnmanagedType.LPWStr)] string pszDefaultExtension);
        void Close(int hr);
        void SetClientGuid(ref Guid guid);
        void ClearClientData();
        void SetFilter(IntPtr pFilter);
    }
    [ComImport, Guid("43826d1e-e718-42ee-bc55-a1e261c37bfe"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
    internal interface IShellItem {
        void BindToHandler(IntPtr pbc, ref Guid bhid, ref Guid riid, out IntPtr ppv);
        void GetParent(out IShellItem ppsi);
        void GetDisplayName(uint sigdnName, out IntPtr ppszName);
        void GetAttributes(uint sfgaoMask, out uint psfgaoAttribs);
        void Compare(IShellItem psi, uint hint, out int piOrder);
    }
    public static class Picker {
        public static string PickFolder(string title) {
            var dlg = (IFileDialog)new FileOpenDialogRCW();
            try {
                uint opts;
                dlg.GetOptions(out opts);
                dlg.SetOptions(opts | 0x20u | 0x40u | 0x800u);
                dlg.SetTitle(title);
                if (dlg.Show(IntPtr.Zero) == 0) {
                    IShellItem item;
                    dlg.GetResult(out item);
                    try {
                        IntPtr ptr;
                        item.GetDisplayName(0x80058000u, out ptr);
                        if (ptr != IntPtr.Zero) {
                            try { return Marshal.PtrToStringUni(ptr); }
                            finally { Marshal.FreeCoTaskMem(ptr); }
                        }
                    } finally {
                        Marshal.ReleaseComObject(item);
                    }
                }
                return null;
            } finally {
                Marshal.ReleaseComObject(dlg);
            }
        }
    }
}
'@
    $p = [LanBeamNative.Picker]::PickFolder('Select folder for LANBeam')
    if ($p) { Write-Output $p }
} catch {
    Add-Type -AssemblyName System.Windows.Forms
    $d = New-Object System.Windows.Forms.FolderBrowserDialog
    $d.Description = 'Select folder for LANBeam'
    if ($d.ShowDialog() -eq [System.Windows.Forms.DialogResult]::OK) { Write-Output $d.SelectedPath }
}
"#
    } else {
        "Add-Type -AssemblyName System.Windows.Forms; $d = New-Object System.Windows.Forms.OpenFileDialog; $d.Title = 'Select file to send via LANBeam'; if ($d.ShowDialog() -eq [System.Windows.Forms.DialogResult]::OK) { Write-Output $d.FileName }"
    };
    let output = std::process::Command::new("powershell")
        .args(["-NoProfile", "-STA", "-Command", script])
        .creation_flags(CREATE_NO_WINDOW)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if s.is_empty() { None } else { Some(s) }
}

async fn api_send_peer(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(st): State<WebState>,
    Json(req): Json<SendPeerRequest>,
) -> Result<StatusCode, (StatusCode, String)> {
    if !addr.ip().is_loopback() {
        return Err((
            StatusCode::FORBIDDEN,
            "Remote peer-send is disabled; open the Web UI on the host PC".to_string(),
        ));
    }
    let src_path = PathBuf::from(&req.path);
    if !src_path.exists() {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("Source path does not exist: {}", src_path.display()),
        ));
    }
    let peer = st
        .registry
        .find_by_query(&req.peer_id)
        .await
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Peer not found".to_string()))?;
    let local_nics = list_active_ipv4_nics();
    let routes = peer.candidate_routes(&local_nics);
    if routes.is_empty() {
        return Err((StatusCode::BAD_GATEWAY, "No reachable IP for peer".to_string()));
    }
    let fp = peer.fingerprint_bytes();
    let qport = peer.quic_port;
    let ptx = st.progress_tx.clone();
    let pin = req.pin;
    let skip_identical = req.skip_identical.unwrap_or(true);
    let safe_udp = req.safe_udp.unwrap_or(false);
    let label = req.path;

    tokio::spawn(async move {
        let _ = ptx.send(TransferProgress {
            direction: "send".into(),
            bytes_done: 0,
            total_bytes: 0,
            speed_mbps: 0.0,
            current_file: format!("Indexing {label}..."),
            finished: false,
            error: None,
        });

        let src_for_manifest = src_path;
        let manifest = match tokio::task::spawn_blocking(move || build_manifest(&[src_for_manifest])).await
        {
            Ok(Ok(m)) => m,
            Ok(Err(e)) => {
                let _ = ptx.send(TransferProgress {
                    direction: "send".into(),
                    bytes_done: 0,
                    total_bytes: 0,
                    speed_mbps: 0.0,
                    current_file: label,
                    finished: true,
                    error: Some(e.to_string()),
                });
                return;
            }
            Err(e) => {
                let _ = ptx.send(TransferProgress {
                    direction: "send".into(),
                    bytes_done: 0,
                    total_bytes: 0,
                    speed_mbps: 0.0,
                    current_file: label,
                    finished: true,
                    error: Some(format!("Manifest worker failed: {e}")),
                });
                return;
            }
        };

        let total_bytes = manifest.total_bytes;
        let requested_conns = if total_bytes >= 64 * 1024 * 1024 && !safe_udp {
            6
        } else {
            1
        };

        let run_attempt = |attempt_routes: Vec<(Ipv4Addr, Option<Ipv4Addr>)>,
                           attempt_safe: bool,
                           attempt_conns: usize| {
            let m_c = &manifest;
            let p_c = &pin;
            let ptx_c = ptx.clone();
            async move {
                let (chosen_ip, ep, conn) = connect_with_options_fallback(
                    &attempt_routes,
                    qport,
                    fp,
                    CongestionMode::Cubic,
                    attempt_safe,
                )
                .await?;
                let local_bind_ip = attempt_routes
                    .iter()
                    .find(|r| r.0 == chosen_ip)
                    .and_then(|r| r.1);
                let target = StripeTarget {
                    peer_ip: chosen_ip,
                    local_bind_ip,
                    primary_port: qport,
                    expected_fp: fp,
                    cc: CongestionMode::Cubic,
                    conns: attempt_conns,
                    skip_identical,
                    safe_udp: attempt_safe,
                };
                let res = send_batch_striped(
                    &conn,
                    Some(target),
                    m_c,
                    p_c,
                    16,
                    true,
                    Some(ptx_c),
                )
                .await;
                ep.wait_idle().await;
                res
            }
        };

        let primary_res = run_attempt(routes.clone(), safe_udp, requested_conns).await;
        if let Err(err) = primary_res {
            if !safe_udp && err.is_transient_quic_drop() {
                eprintln!(
                    "Web QUIC primary drop ({err}); retrying in Safe UDP mode (no USO/GSO, 1 conn)..."
                );
                let _ = ptx.send(TransferProgress {
                    direction: "send".into(),
                    bytes_done: 0,
                    total_bytes,
                    speed_mbps: 0.0,
                    current_file: "Retrying in Safe UDP mode (disabling USO/GSO)...".into(),
                    finished: false,
                    error: None,
                });
                let mut fallback_routes = routes;
                if fallback_routes.len() > 1 {
                    fallback_routes.rotate_left(1);
                }
                if let Err(retry_err) = run_attempt(fallback_routes, true, 1).await {
                    eprintln!("Web QUIC safe-mode retry error: {retry_err}");
                    let _ = ptx.send(TransferProgress {
                        direction: "send".into(),
                        bytes_done: 0,
                        total_bytes,
                        speed_mbps: 0.0,
                        current_file: label,
                        finished: true,
                        error: Some(retry_err.to_string()),
                    });
                }
            } else {
                eprintln!("Web QUIC send error: {err}");
                let _ = ptx.send(TransferProgress {
                    direction: "send".into(),
                    bytes_done: 0,
                    total_bytes,
                    speed_mbps: 0.0,
                    current_file: label,
                    finished: true,
                    error: Some(err.to_string()),
                });
            }
        }
    });
    Ok(StatusCode::ACCEPTED)
}

async fn api_bench_peer(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(st): State<WebState>,
    Json(req): Json<BenchPeerRequest>,
) -> Result<Json<BenchPeerResponse>, (StatusCode, String)> {
    if !addr.ip().is_loopback() {
        return Err((
            StatusCode::FORBIDDEN,
            "Benchmark is only allowed from this host PC".to_string(),
        ));
    }
    let peer = st
        .registry
        .find_by_query(&req.peer_id)
        .await
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Peer not found".to_string()))?;
    let local_nics = list_active_ipv4_nics();
    let routes = peer.candidate_routes(&local_nics);
    if routes.is_empty() {
        return Err((StatusCode::BAD_GATEWAY, "No reachable IP for peer".to_string()));
    }
    let mb = req.mb.unwrap_or(128).clamp(16, 1024);
    let conns = req.conns.unwrap_or(6).clamp(1, 8);
    let fp = peer.fingerprint_bytes();
    let qport = peer.quic_port;
    let (chosen_ip, ep, conn) = connect_with_alpn_fallback(
        &routes,
        qport,
        fp,
        CongestionMode::Cubic,
        vec![ALPN_BENCH_V2.to_vec(), ALPN_BENCH.to_vec()],
    )
    .await
    .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;

    let local_bind_ip = routes.iter().find(|r| r.0 == chosen_ip).and_then(|r| r.1);
    let target = StripeTarget {
        peer_ip: chosen_ip,
        local_bind_ip,
        primary_port: qport,
        expected_fp: fp,
        cc: CongestionMode::Cubic,
        conns,
        skip_identical: false,
        safe_udp: false,
    };
    let (bytes, elapsed) =
        send_benchmark_striped(&conn, Some(target), mb, 8, &req.pin, Some(st.progress_tx.clone()))
            .await
            .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    ep.wait_idle().await;
    let secs = elapsed.as_secs_f64().max(0.001);
    let mbps = (bytes as f64 / (1024.0 * 1024.0)) / secs;
    let gbps = (bytes as f64 * 8.0 / 1_000_000_000.0) / secs;
    Ok(Json(BenchPeerResponse {
        bytes,
        secs,
        mbps,
        gbps,
    }))
}

async fn api_get_snippets(State(st): State<WebState>) -> Json<Vec<String>> {
    Json(st.snippets.read().await.clone())
}

async fn api_post_snippet(
    State(st): State<WebState>,
    Json(req): Json<SnippetRequest>,
) -> StatusCode {
    let mut list = st.snippets.write().await;
    list.insert(0, req.text);
    list.truncate(20);
    StatusCode::OK
}

async fn api_ws(ws: WebSocketUpgrade, State(st): State<WebState>) -> impl IntoResponse {
    ws.on_upgrade(move |mut socket| async move {
        let mut rx = st.progress_tx.subscribe();
        while let Ok(msg) = rx.recv().await {
            if let Ok(json) = serde_json::to_string(&msg)
                && socket
                    .send(axum::extract::ws::Message::Text(json.into()))
                    .await
                    .is_err()
            {
                break;
            }
        }
    })
}

fn percent_encode_utf8(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(*b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn percent_decode(s: &str) -> String {
    let mut out = Vec::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(b) = u8::from_str_radix(hex_str, 16)
        {
            out.push(b);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn web_server_serves_index_and_upload_raw() {
        let dir = std::env::temp_dir().join("lanbeam_web_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let (listener, port) = bind_web_listener(0).await.unwrap();
        let (ptx, _) = broadcast::channel(16);
        let state = WebState {
            out_dir: Arc::new(RwLock::new(dir.clone())),
            persist_out_dir: false,
            web_port: port,
            quic_port: 53319,
            pin: "123-456".into(),
            registry: PeerRegistry::new(),
            progress_tx: ptx,
            snippets: Arc::new(RwLock::new(Vec::new())),
        };
        let app = build_router(state);
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });

        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream
            .write_all(b"PUT /api/upload-raw HTTP/1.1\r\nHost: localhost\r\nX-Rel-Path: sub/test.txt\r\nContent-Length: 11\r\nConnection: close\r\n\r\nhello world")
            .await
            .unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.unwrap();
        assert!(resp.starts_with("HTTP/1.1 200"));
        assert_eq!(std::fs::read(dir.join("sub/test.txt")).unwrap(), b"hello world");

        // Verify streaming ZIP download includes sub/test.txt with PKZIP signature
        let mut zstream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        zstream
            .write_all(b"GET /api/download-zip HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut zbytes = Vec::new();
        zstream.read_to_end(&mut zbytes).await.unwrap();
        let header_end = zbytes.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let headers_str = String::from_utf8_lossy(&zbytes[..header_end]);
        assert!(headers_str.starts_with("HTTP/1.1 200"));
        let raw_body = &zbytes[header_end..];
        let zip_body = if headers_str.to_ascii_lowercase().contains("transfer-encoding: chunked") {
            let mut decoded = Vec::new();
            let mut pos = 0;
            while pos < raw_body.len() {
                let line_end = raw_body[pos..].windows(2).position(|w| w == b"\r\n").unwrap() + pos;
                let size_hex = std::str::from_utf8(&raw_body[pos..line_end]).unwrap().trim();
                let chunk_len = usize::from_str_radix(size_hex, 16).unwrap();
                pos = line_end + 2;
                if chunk_len == 0 {
                    break;
                }
                decoded.extend_from_slice(&raw_body[pos..pos + chunk_len]);
                pos += chunk_len + 2;
            }
            decoded
        } else {
            raw_body.to_vec()
        };
        assert!(zip_body.starts_with(b"PK\x03\x04"));
        assert!(zip_body.windows(12).any(|w| w == b"sub/test.txt"));
        assert!(zip_body.windows(11).any(|w| w == b"hello world"));
        assert!(zip_body.windows(4).any(|w| w == b"PK\x05\x06"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn non_loopback_rejected_for_host_only_endpoints() {
        let (ptx, _) = broadcast::channel(4);
        let state = WebState {
            out_dir: Arc::new(RwLock::new(std::env::temp_dir())),
            persist_out_dir: false,
            web_port: 8080,
            quic_port: 53319,
            pin: "777-888".into(),
            registry: PeerRegistry::new(),
            progress_tx: ptx,
            snippets: Arc::new(RwLock::new(Vec::new())),
        };
        let remote = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 50), 12345));
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 12345));

        let remote_info = api_info(ConnectInfo(remote), State(state.clone())).await;
        assert!(remote_info.0.pin.is_none());
        assert!(remote_info.0.out_dir.is_none());
        let local_info = api_info(ConnectInfo(local), State(state.clone())).await;
        assert_eq!(local_info.0.pin.as_deref(), Some("777-888"));
        assert!(local_info.0.out_dir.is_some());

        assert_eq!(
            api_open_folder(ConnectInfo(remote), State(state.clone())).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            api_delete_file(ConnectInfo(remote), State(state.clone()), Path("x.txt".into())).await,
            StatusCode::FORBIDDEN
        );
        let set_res = api_set_out_dir(
            ConnectInfo(remote),
            State(state.clone()),
            Json(SetOutDirRequest { path: "C:\\tmp".into() }),
        )
        .await;
        assert!(matches!(set_res, Err((StatusCode::FORBIDDEN, _))));
        let bench_res = api_bench_peer(
            ConnectInfo(remote),
            State(state.clone()),
            Json(BenchPeerRequest {
                peer_id: "p".into(),
                pin: "123-456".into(),
                mb: Some(64),
                conns: Some(2),
            }),
        )
        .await;
        assert!(matches!(bench_res, Err((StatusCode::FORBIDDEN, _))));
        let pick_res = api_pick_path(
            ConnectInfo(remote),
            Json(PickPathRequest { kind: "file".into() }),
        )
        .await;
        assert!(matches!(pick_res, Err(StatusCode::FORBIDDEN)));
        let res = api_send_peer(
            ConnectInfo(remote),
            State(state),
            Json(SendPeerRequest {
                peer_id: "p".into(),
                path: "x".into(),
                pin: "123-456".into(),
                skip_identical: None,
                safe_udp: None,
            }),
        )
        .await;
        assert!(matches!(res, Err((StatusCode::FORBIDDEN, _))));
    }

    #[tokio::test]
    async fn preflight_set_dir_and_upload_bundle() {
        let base = std::env::temp_dir().join("lanbeam_web_v04_test");
        let _ = std::fs::remove_dir_all(&base);
        let dir1 = base.join("dir1");
        let dir2 = base.join("dir2");
        std::fs::create_dir_all(&dir1).unwrap();
        std::fs::create_dir_all(&dir2).unwrap();

        let (ptx, _) = broadcast::channel(8);
        let state = WebState {
            out_dir: Arc::new(RwLock::new(dir1.clone())),
            persist_out_dir: false,
            web_port: 8080,
            quic_port: 53319,
            pin: "123-456".into(),
            registry: PeerRegistry::new(),
            progress_tx: ptx,
            snippets: Arc::new(RwLock::new(Vec::new())),
        };
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 12345));

        let ok = api_preflight_upload(
            State(state.clone()),
            Json(PreflightUploadRequest {
                total_bytes: 1024,
                max_single_file: 1024,
                files: Vec::new(),
                skip_identical: false,
            }),
        )
        .await;
        assert!(ok.is_ok());

        let too_big = api_preflight_upload(
            State(state.clone()),
            Json(PreflightUploadRequest {
                total_bytes: u64::MAX / 2,
                max_single_file: 1024,
                files: Vec::new(),
                skip_identical: false,
            }),
        )
        .await;
        assert!(matches!(too_big, Err((StatusCode::INSUFFICIENT_STORAGE, _))));

        let _ = api_set_out_dir(
            ConnectInfo(local),
            State(state.clone()),
            Json(SetOutDirRequest {
                path: dir2.to_string_lossy().to_string(),
            }),
        )
        .await
        .unwrap();

        // Pack 2 valid small files into a binary upload bundle
        let mut bundle = Vec::new();
        for (p, data) in [("nested/a.txt", b"alpha" as &[u8]), ("b.txt", b"beta")] {
            bundle.extend_from_slice(&(p.len() as u16).to_be_bytes());
            bundle.extend_from_slice(p.as_bytes());
            bundle.extend_from_slice(&(data.len() as u32).to_be_bytes());
            bundle.extend_from_slice(data);
        }
        let res = api_upload_bundle(State(state.clone()), Bytes::from(bundle))
            .await
            .unwrap();
        assert_eq!(res.0.files, 2);
        assert_eq!(res.0.bytes, 9);
        assert_eq!(std::fs::read(dir2.join("nested/a.txt")).unwrap(), b"alpha");
        assert_eq!(std::fs::read(dir2.join("b.txt")).unwrap(), b"beta");

        // Reject traversal paths cleanly inside bundle
        let mut bad = Vec::new();
        let p = "../escape.txt";
        bad.extend_from_slice(&(p.len() as u16).to_be_bytes());
        bad.extend_from_slice(p.as_bytes());
        bad.extend_from_slice(&4u32.to_be_bytes());
        bad.extend_from_slice(b"evil");
        let bad_res = api_upload_bundle(State(state), Bytes::from(bad)).await;
        assert!(matches!(bad_res, Err((StatusCode::BAD_REQUEST, _))));

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn zip64_headers_emitted_above_4gb() {
        let lfh64 = build_zip_lfh(b"huge.bin", true);
        assert_eq!(&lfh64[4..6], &45u16.to_le_bytes());
        let dd64 = build_zip_dd(0x1234_5678, 5_000_000_000u64, true);
        assert_eq!(dd64.len(), 24);
        let cd_eocd = build_zip_central_directory_and_eocd(
            &[ZipCdEntry {
                name: b"huge.bin".to_vec(),
                crc32: 0x1234_5678,
                size: 5_000_000_000u64,
                offset: 0,
            }],
            5_000_000_100u64,
        );
        // Must contain ZIP64 Extra Field tag (0x0001), ZIP64 EOCD (PK\x06\x06), Locator (PK\x06\x07), and EOCD (PK\x05\x06)
        assert!(cd_eocd.windows(4).any(|w| w == 0x0606_4b50u32.to_le_bytes()));
        assert!(cd_eocd.windows(4).any(|w| w == 0x0706_4b50u32.to_le_bytes()));
        assert!(cd_eocd.windows(4).any(|w| w == 0x0605_4b50u32.to_le_bytes()));
    }

    #[test]
    fn upload_raw_drop_guard_cleans_part_on_abort() {
        let dir = std::env::temp_dir().join("lanbeam_part_drop_guard_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let part = dir.join("aborted.bin.lanbeam.part");
        std::fs::write(&part, b"partial-data").unwrap();
        {
            let _guard = PartFileCleanupGuard {
                path: Some(part.clone()),
            };
        }
        assert!(!part.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn upload_bundle_deduplicates_collisions_and_set_dir_checks_writability() {
        let base = std::env::temp_dir().join("lanbeam_v05_web_checks");
        let _ = std::fs::remove_dir_all(&base);
        let dir = base.join("out");
        std::fs::create_dir_all(&dir).unwrap();

        let (ptx, _) = broadcast::channel(8);
        let state = WebState {
            out_dir: Arc::new(RwLock::new(dir.clone())),
            persist_out_dir: false,
            web_port: 8080,
            quic_port: 53319,
            pin: "123-456".into(),
            registry: PeerRegistry::new(),
            progress_tx: ptx,
            snippets: Arc::new(RwLock::new(Vec::new())),
        };
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 12345));

        // Passing an existing regular file instead of directory must fail cleanly
        let regular_file = base.join("not_a_dir.txt");
        std::fs::write(&regular_file, b"x").unwrap();
        let bad_dir = api_set_out_dir(
            ConnectInfo(local),
            State(state.clone()),
            Json(SetOutDirRequest {
                path: regular_file.to_string_lossy().to_string(),
            }),
        )
        .await;
        assert!(matches!(bad_dir, Err((StatusCode::BAD_REQUEST, _))));

        // Same path appearing twice in a single bundle must rename instead of overwriting
        let mut bundle = Vec::new();
        for payload in [b"first" as &[u8], b"second"] {
            let p = "dup.txt";
            bundle.extend_from_slice(&(p.len() as u16).to_be_bytes());
            bundle.extend_from_slice(p.as_bytes());
            bundle.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            bundle.extend_from_slice(payload);
        }
        let res = api_upload_bundle(State(state), Bytes::from(bundle))
            .await
            .unwrap();
        assert_eq!(res.0.files, 2);
        assert_eq!(std::fs::read(dir.join("dup.txt")).unwrap(), b"first");
        assert_eq!(std::fs::read(dir.join("dup (1).txt")).unwrap(), b"second");

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn pna_cors_upload_routes_and_nonexistent_send_path() {
        let base = std::env::temp_dir().join("lanbeam_v051_web_pna_test");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let (ptx, _) = broadcast::channel(8);
        let state = WebState {
            out_dir: Arc::new(RwLock::new(base.clone())),
            persist_out_dir: false,
            web_port: 8080,
            quic_port: 53319,
            pin: "123-456".into(),
            registry: PeerRegistry::new(),
            progress_tx: ptx,
            snippets: Arc::new(RwLock::new(Vec::new())),
        };
        let local = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 12345));

        // 1. Nonexistent path in api_send_peer fails cleanly with BAD_REQUEST before dialing peers
        let bad_send = api_send_peer(
            ConnectInfo(local),
            State(state.clone()),
            Json(SendPeerRequest {
                peer_id: "p".into(),
                path: base.join("does_not_exist").to_string_lossy().to_string(),
                pin: "123-456".into(),
                skip_identical: Some(true),
                safe_udp: None,
            }),
        )
        .await;
        assert!(matches!(bad_send, Err((StatusCode::BAD_REQUEST, _))));

        // 2. Real HTTP OPTIONS preflight + GET over loopback verify PNA headers strictly on upload/info routes
        let (listener, port) = bind_web_listener(0).await.unwrap();
        let app = build_router(state).into_make_service_with_connect_info::<SocketAddr>();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        stream
            .write_all(
                format!(
                    "OPTIONS /api/upload-raw HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://10.0.0.5:8080\r\nAccess-Control-Request-Method: PUT\r\nAccess-Control-Request-Headers: X-Rel-Path\r\nAccess-Control-Request-Private-Network: true\r\nConnection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut resp = Vec::new();
        stream.read_to_end(&mut resp).await.unwrap();
        let resp_str = String::from_utf8_lossy(&resp).to_ascii_lowercase();
        assert!(resp_str.contains("204 no content"));
        assert!(resp_str.contains("access-control-allow-origin: *"));
        assert!(resp_str.contains("access-control-allow-private-network: true"));
        assert!(resp_str.contains("x-rel-path"));

        // Non-upload sensitive route must NOT expose wildcard CORS / PNA headers
        let mut s2 = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        s2.write_all(
            format!(
                "OPTIONS /api/set-out-dir HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nOrigin: http://10.0.0.5:8080\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut resp2 = Vec::new();
        s2.read_to_end(&mut resp2).await.unwrap();
        let resp2_str = String::from_utf8_lossy(&resp2).to_ascii_lowercase();
        assert!(!resp2_str.contains("access-control-allow-origin"));
        assert!(!resp2_str.contains("access-control-allow-private-network"));

        srv.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn http_preflight_skip_identical_and_mtime_preservation() {
        let base = std::env::temp_dir().join("lanbeam_v052_http_resume_test");
        let _ = std::fs::remove_dir_all(&base);
        let dir = base.join("out");
        std::fs::create_dir_all(dir.join("game")).unwrap();
        let existing_file = dir.join("game/data.rpf");
        std::fs::write(&existing_file, vec![0x5Au8; 4096]).unwrap();
        let mtime_secs = 1_700_000_123i64;
        std::fs::File::options()
            .write(true)
            .open(&existing_file)
            .unwrap()
            .set_modified(
                std::time::UNIX_EPOCH + std::time::Duration::from_secs(mtime_secs as u64),
            )
            .unwrap();

        let (ptx, _) = broadcast::channel(8);
        let state = WebState {
            out_dir: Arc::new(RwLock::new(dir.clone())),
            persist_out_dir: false,
            web_port: 8080,
            quic_port: 53319,
            pin: "123-456".into(),
            registry: PeerRegistry::new(),
            progress_tx: ptx,
            snippets: Arc::new(RwLock::new(Vec::new())),
        };

        let pre = api_preflight_upload(
            State(state.clone()),
            Json(PreflightUploadRequest {
                total_bytes: 5120,
                max_single_file: 4096,
                skip_identical: true,
                files: vec![
                    PreflightFileEntry {
                        rel_path: "game/data.rpf".into(),
                        size: 4096,
                        mtime_secs,
                    },
                    PreflightFileEntry {
                        rel_path: "game/new.bin".into(),
                        size: 1024,
                        mtime_secs,
                    },
                ],
            }),
        )
        .await
        .unwrap()
        .0;
        assert_eq!(pre.skip_paths, vec!["game/data.rpf".to_string()]);

        let mut req = Request::builder()
            .method("PUT")
            .uri("/api/upload-raw")
            .header("x-rel-path", "game/new.bin")
            .header("x-mtime-secs", mtime_secs.to_string())
            .header("content-length", "4")
            .body(Body::from("test"))
            .unwrap();
        *req.method_mut() = Method::PUT;
        let st = api_upload_raw(State(state), HeaderMap::from_iter([
            (
                header::HeaderName::from_static("x-rel-path"),
                HeaderValue::from_static("game/new.bin"),
            ),
            (
                header::HeaderName::from_static("x-mtime-secs"),
                HeaderValue::from_str(&mtime_secs.to_string()).unwrap(),
            ),
            (header::CONTENT_LENGTH, HeaderValue::from_static("4")),
        ]), req)
        .await
        .unwrap();
        assert_eq!(st, StatusCode::OK);
        let new_meta = std::fs::metadata(dir.join("game/new.bin")).unwrap();
        let saved_secs = new_meta
            .modified()
            .unwrap()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert!(saved_secs.abs_diff(mtime_secs as u64) <= 1);

        let _ = std::fs::remove_dir_all(&base);
    }
}
