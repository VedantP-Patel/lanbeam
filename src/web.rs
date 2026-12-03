use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path, Request, State, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use futures_util::TryStreamExt;
use qrcode::QrCode;
use qrcode::render::svg;
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::net::TcpListener;
use tokio::sync::{RwLock, broadcast};
use tokio_util::io::StreamReader;

use crate::discovery::{LocalNicInfo, PeerRegistry, list_active_ipv4_nics};
use crate::manifest::{ConflictPolicy, build_manifest, sanitize_rel_path};
use crate::transfer::{TransferProgress, resolve_conflict_path, send_batch};
use crate::transport::{CongestionMode, connect_with_fallback};
use crate::win_sys::{rename_with_retry, to_extended_path};

#[derive(RustEmbed)]
#[folder = "ui/"]
struct UiAssets;

#[derive(Clone)]
pub struct WebState {
    pub out_dir: PathBuf,
    pub web_port: u16,
    pub quic_port: u16,
    pub registry: PeerRegistry,
    pub progress_tx: broadcast::Sender<TransferProgress>,
    pub snippets: Arc<RwLock<Vec<String>>>,
}

#[derive(Serialize)]
struct NodeInfoResponse {
    web_port: u16,
    quic_port: u16,
    nics: Vec<LocalNicInfo>,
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
    Router::new()
        .route("/", get(serve_index))
        .route("/styles.css", get(serve_css))
        .route("/app.js", get(serve_js))
        .route("/api/info", get(api_info))
        .route("/api/qr", get(api_qr))
        .route("/api/peers", get(api_peers))
        .route("/api/files", get(api_list_files))
        .route("/api/files/{*name}", get(api_download_file))
        .route("/api/snippets", get(api_get_snippets).post(api_post_snippet))
        .route("/api/open-folder", post(api_open_folder))
        .route("/api/send-peer", post(api_send_peer))
        .route(
            "/api/upload-raw",
            put(api_upload_raw).layer(DefaultBodyLimit::disable()),
        )
        .route("/download/lanbeam.exe", get(api_download_self))
        .route("/ws", get(api_ws))
        .with_state(state)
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

async fn api_info(State(st): State<WebState>) -> Json<NodeInfoResponse> {
    Json(NodeInfoResponse {
        web_port: st.web_port,
        quic_port: st.quic_port,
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

async fn api_peers(State(st): State<WebState>) -> Json<Vec<crate::discovery::DiscoveredPeer>> {
    Json(st.registry.list_active().await)
}

async fn api_list_files(State(st): State<WebState>) -> Json<Vec<SharedFileEntry>> {
    let out_dir = st.out_dir.clone();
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
    let full = to_extended_path(&st.out_dir.join(safe));
    let file = tokio::fs::File::open(&full)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    let stream = tokio_util::io::ReaderStream::new(file);
    let body = Body::from_stream(stream);
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{}\"", name.replace('"', "_")),
            ),
        ],
        body,
    )
        .into_response())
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

    let safe_rel = sanitize_rel_path(&raw_rel).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut skip = std::collections::HashSet::new();
    let final_path = resolve_conflict_path(
        &st.out_dir.join(&safe_rel),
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
    let part_path = PathBuf::from(format!("{}.lanbeam.part", final_path.display()));
    let file = tokio::fs::File::create(to_extended_path(&part_path))
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let mut writer = BufWriter::with_capacity(1024 * 1024, file);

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
    drop(writer);

    let final_clone = final_path.clone();
    let part_clone = part_path.clone();
    tokio::task::spawn_blocking(move || rename_with_retry(&part_clone, &final_clone))
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let _ = st.progress_tx.send(TransferProgress {
        direction: "browser-upload".into(),
        bytes_done: written,
        total_bytes: written,
        speed_mbps: 0.0,
        current_file: raw_rel,
        finished: true,
        error: None,
    });

    Ok(StatusCode::OK)
}

async fn api_open_folder(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(st): State<WebState>,
) -> StatusCode {
    if !addr.ip().is_loopback() {
        return StatusCode::FORBIDDEN;
    }
    let _ = open::that(&st.out_dir);
    StatusCode::OK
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
    let manifest = build_manifest(&[PathBuf::from(&req.path)])
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let total_bytes = manifest.total_bytes;
    let fp = peer.fingerprint_bytes();
    let qport = peer.quic_port;
    let ptx = st.progress_tx.clone();
    let pin = req.pin;
    let label = req.path;

    tokio::spawn(async move {
        match connect_with_fallback(&routes, qport, fp, CongestionMode::Cubic).await {
            Ok((_chosen_ip, ep, conn)) => {
                if let Err(e) = send_batch(&conn, &manifest, &pin, 16, true, Some(ptx.clone())).await {
                    eprintln!("Web QUIC send error: {e}");
                    let _ = ptx.send(TransferProgress {
                        direction: "send".into(),
                        bytes_done: 0,
                        total_bytes,
                        speed_mbps: 0.0,
                        current_file: label,
                        finished: true,
                        error: Some(e.to_string()),
                    });
                }
                ep.wait_idle().await;
            }
            Err(e) => {
                eprintln!("Web QUIC connect error: {e}");
                let _ = ptx.send(TransferProgress {
                    direction: "send".into(),
                    bytes_done: 0,
                    total_bytes,
                    speed_mbps: 0.0,
                    current_file: label,
                    finished: true,
                    error: Some(e.to_string()),
                });
            }
        }
    });
    Ok(StatusCode::ACCEPTED)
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
            out_dir: dir.clone(),
            web_port: port,
            quic_port: 53319,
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
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn non_loopback_rejected_for_open_folder_and_send_peer() {
        let (ptx, _) = broadcast::channel(4);
        let state = WebState {
            out_dir: std::env::temp_dir(),
            web_port: 8080,
            quic_port: 53319,
            registry: PeerRegistry::new(),
            progress_tx: ptx,
            snippets: Arc::new(RwLock::new(Vec::new())),
        };
        let remote = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 1, 50), 12345));
        assert_eq!(
            api_open_folder(ConnectInfo(remote), State(state.clone())).await,
            StatusCode::FORBIDDEN
        );
        let res = api_send_peer(
            ConnectInfo(remote),
            State(state),
            Json(SendPeerRequest {
                peer_id: "p".into(),
                path: "x".into(),
                pin: "123-456".into(),
            }),
        )
        .await;
        assert!(matches!(res, Err((StatusCode::FORBIDDEN, _))));
    }
}
