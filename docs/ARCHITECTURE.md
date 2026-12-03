# LANBeam Architecture & Wire Protocol

## 1. Multi-NIC Hot-Plug Discovery
- **Multicast Group & Subnet Broadcast**: `224.0.0.167:53318` (UDP), plus directed IPv4 subnet broadcast per active NIC.
- **Windows Multi-NIC & Link-Local Fix**:
  - Uses `if-addrs` with the `link-local` feature enabled and filters for `is_oper_up()` interfaces, ensuring active `169.254.x.x` direct Ethernet links are always enumerated alongside Wi-Fi while dormant/tentative virtual adapters are ignored.
  - Every 3 seconds, the discovery listener reconciles active interfaces—re-joining multicast if an Ethernet cable is hot-unplugged and replugged.
  - The announcer sets `IP_MULTICAST_IF` (`set_multicast_if_v4`) on each NIC socket so Windows does not route `224.0.0.167` packets out of Wi-Fi instead of Ethernet.
  - Non-listening scanner/sender invocations (`quic_port == 0 && web_port == 0`) listen without broadcasting port-0 beacons.
- **Route Prioritization & Fallback**: `DiscoveredPeer::candidate_routes()` records observed `recv_from` source IPs and produces an ordered route list: (1) Direct Ethernet `169.254.x.x` pair, (2) same-subnet LAN IP, (3) fallback advertised/observed IPs.

## 2. Per-NIC QUIC Transport & Security
- **Per-Interface Server Binding + Hot-Plug Watcher**: Binds a `quinn::Endpoint` per active IPv4 NIC (with up to `16 MiB` `SO_RCVBUF`/`SO_SNDBUF`) to avoid Windows `0.0.0.0` `IP_PKTINFO` `WSAEINVAL` (10022) errors. A 3-second NIC watcher dynamically binds new `Endpoint`s when an Ethernet cable is plugged in after startup and prunes removed NICs.
- **LAN Transport Tuning & ALPN**: Negotiates `lanbeam/4` (on-demand multi-connection striped pipelined transfer up to `--conns` QUIC connections), `lanbeam/3`, `lanbeam/2`, `lanbeam/1`, or `lanbeam/bench-v2` / `lanbeam/bench-v1`. Prioritizes `TLS13_AES_128_GCM_SHA256` ahead of AES-256-GCM, sets `CubicConfig::initial_window(512 KiB)`, `initial_mtu(1452)`, `MtuDiscoveryConfig` (`upper_bound(8942)`), `initial_rtt(2ms)`, `packet_threshold(6)`, `enable_segmentation_offload(true)`, `AckFrequencyConfig` (`16`, `2ms`, reorder `8`), `32 MiB` stream receive window, and `128 MiB` connection windows.
- **On-Demand Multi-Connection Striping (`lanbeam/4`)**: Sender frames `requested_conns: u8` (`6` auto for `>= 64 MiB`, `1` otherwise) right after `manifest`; receiver ONLY binds `(requested_conns - 1)` extra ephemeral UDP sockets when `requested_conns > 1` (`0` sockets bound for small batches), exchanging `SessionStripeInfo` so secondary workers dial concurrently via `[0xFE][token: 16B]`.
- **Route Fallback & Direct-IP Binding**: `connect_with_fallback()` tries each route from `candidate_routes()` with a 3.5s per-route timeout when multiple routes exist, and `infer_local_bind_ip()` binds direct `--to <IP>` connections to the matching local NIC rather than `0.0.0.0`.
- **Handshake (`Stream 0`)**:
  1. Ephemeral TLS 1.3 (`rustls` + `ring` AES-128-GCM) with SHA-256 certificate fingerprint pinning.
  2. **SPAKE2 (`Ed25519Group`)** mutual key agreement + BLAKE3 constant-time key confirmation tag.
  3. `TransferManifest` exchange (no pre-hashing stall; transfer starts in `<50 ms`).
  4. Receiver `ReceiverAcceptance` (disk-space accounting for resumed `.part` bytes, FAT32 checks, conflict resolution, and `.lanbeam.state` resume bitmap; on disk/FAT32 failure, sends `accepted: false` + framed explicit error reason).

## 3. Dual-Lane Data Plane (`lanbeam/4` Striped + `lanbeam/2` Persistent Pipelining)
- **Lane A (`0x01` — Large Files `>= 256 KiB`)**:
  - Opens persistent bidirectional worker streams striped across `1..8` QUIC connections and pipelines up to 4 in-flight frames per stream via zero-copy `SendStream::write_all_chunks(Bytes::from_owner(PooledChunkBuf))`, automatically returning `4 MiB` buffers to `BufferPool` on ACK drop without realloc/memset churn.
  - Sender & receiver workers use single-core AVX2/SIMD `blake3::hash` when concurrent workers saturate CPU cores (avoiding nested Rayon thread contention), plus 3-strike adaptive LZ4 compression.
  - Receiver preallocates contiguous NTFS clusters via `SetFileInformationByHandle(FileAllocationInfo = 5)` keeping `EOF = VDL = 0`, verifies chunks in parallel, and drains out-of-order chunks sequentially through a bounded `SeqWriteReorderer` (up to `16` chunks = `64 MiB` per file) so NTFS `ValidDataLength` never zero-fills gaps.
  - Cancel-safe control-stream completion (`oneshot` reader + `ctrl_send.finish()` + `ctrl_send.stopped()`) avoids mid-frame cancellation and eliminates tail shutdown stalls.
- **Lane B (`0x02` — Small Files `< 256 KiB`)**:
  - Packs small files into compact micro-bundles capped at `4 MiB` OR `128` files (`MICRO_BUNDLE_MAX_FILES`), fans out reads/writes via `rayon::par_iter()` with deduplicated `create_dir_all`, and sets timestamps on already-open file handles via `apply_mtime_on_handle`.

## 4. Embedded Web UI & Self-Bootstrap
- `axum` + `rust-embed` serves `ui/` with shared `Arc<RwLock<PathBuf>>` destination management (`POST /api/set-out-dir` loopback-only with write-permission probe + `%LOCALAPPDATA%\LANBeam\config.json` persistence when `--out` is omitted), upfront disk/FAT32 validation (`POST /api/preflight-upload` returning `507` before byte 1), parallel Rayon small-file batch upload (`PUT /api/upload-bundle` with intra-bundle collision renaming), `PUT /api/upload-raw` (`DefaultBodyLimit::disable()`, `Content-Length` pre-check, RAII `PartFileCleanupGuard` cleaning `.part` on client abort), streaming STORE-mode **ZIP64** `GET /api/download-zip`, 4-way parallel **Save All to Folder...** (`window.showDirectoryPicker`), 1-click **Test Speed** (`POST /api/bench-peer`, loopback-only), searchable/capped file list, and loopback-only Pairing PIN / `POST /api/send-peer` / `DELETE /api/files/{*name}` / `POST /api/open-folder`.
