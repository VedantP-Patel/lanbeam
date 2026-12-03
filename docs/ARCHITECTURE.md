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
- **LAN Transport Tuning & ALPN**: Negotiates `lanbeam/3` (multi-connection striped pipelined transfer across `--conns` QUIC connections), `lanbeam/2` (single-connection persistent pipelined worker streams), `lanbeam/1` (legacy fallback), or `lanbeam/bench-v2` / `lanbeam/bench-v1` (synthetic zero-disk benchmark). Configures `initial_mtu(1452)`, `MtuDiscoveryConfig` (`upper_bound(8942)`), `initial_rtt(5ms)`, `AckFrequencyConfig` (threshold `8`, `max_ack_delay=2ms`), `32 MiB` stream receive window, and `128 MiB` connection send/receive windows.
- **Multi-Connection Striping (`lanbeam/3`)**: After SPAKE2 auth + `ReceiverAcceptance`, `lanbeam/3` exchanges a 16-byte `SessionStripeInfo` token and optional ephemeral `extra_ports` so secondary QUIC `Endpoint`s connect concurrently, send `[0xFE][token: 16B]`, and feed parallel worker streams across independent OS UDP sockets while falling back transparently to `primary_port` if ephemeral ports are firewalled.
- **Route Fallback & Direct-IP Binding**: `connect_with_fallback()` tries each route from `candidate_routes()` with a 3.5s per-route timeout when multiple routes exist, and `infer_local_bind_ip()` binds direct `--to <IP>` connections to the matching local NIC rather than `0.0.0.0`.
- **Handshake (`Stream 0`)**:
  1. Ephemeral TLS 1.3 (`rustls` + `ring` AES-128-GCM) with SHA-256 certificate fingerprint pinning.
  2. **SPAKE2 (`Ed25519Group`)** mutual key agreement + BLAKE3 constant-time key confirmation tag.
  3. `TransferManifest` exchange (no pre-hashing stall; transfer starts in `<50 ms`).
  4. Receiver `ReceiverAcceptance` (disk-space accounting for resumed `.part` bytes, FAT32 checks, conflict resolution, and `.lanbeam.state` resume bitmap; on disk/FAT32 failure, sends `accepted: false` + framed explicit error reason).

## 3. Dual-Lane Data Plane (`lanbeam/3` Striped + `lanbeam/2` Persistent Pipelining)
- **Lane A (`0x01` — Large Files `>= 256 KiB`)**:
  - Opens persistent bidirectional worker streams striped across `1..8` QUIC connections and pipelines up to 4 in-flight frames per stream via zero-copy `SendStream::write_all_chunks(Bytes)` (`512 KiB`–`4 MiB` chunks, upgrading to `4 MiB` at `>= 256 MiB`), with concurrent 10-byte FIFO ACKs and parallel `blake3::Hasher::update_rayon` (`>= 512 KiB`).
  - Sender dispatches chunks in strictly ascending `(file_id, chunk_idx)` order to avoid Windows NTFS `ValidDataLength` out-of-order zero-fill amplification, uses a `ReadHandlePool` (`FILE_FLAG_SEQUENTIAL_SCAN`) + `BufferPool`, offloads `blake3` + adaptive 64 KiB `lz4_flex` probing into `spawn_blocking`, and trips a 3-strike per-file compression circuit-breaker on incompressible files.
  - Receiver validates wire payload bounds (`16 MiB` cap) and `chunk_idx < total_chunks`, offloads LZ4 decompression + BLAKE3 verification + `FileHandlePool` (`seek_write` / `write_at`) writes into `spawn_blocking`, updates a `bincode` `ResumeBitfield` (validated against `file_size`, `chunk_size`, `total_chunks`, and `mtime_secs`), and finalizes each file immediately upon its final chunk (`sync_all()`, AV-retry rename, `.state` cleanup).
  - Cancel-safe control-stream completion (`oneshot` reader + `ctrl_send.finish()` + `ctrl_send.stopped()`) avoids mid-frame cancellation and eliminates tail shutdown stalls.
- **Lane B (`0x02` — Small Files `< 256 KiB`)**:
  - Packs small files into compact 4 MiB micro-bundles (`[4B file_id][4B len][bytes]`) with bundle-level `BLAKE3` and optional `lz4_flex` compression, streamed over the same worker pool and unpacked in `spawn_blocking` with strict bounds checks.

## 4. Embedded Web UI & Self-Bootstrap
- `axum` + `rust-embed` serves `ui/` with shared `Arc<RwLock<PathBuf>>` destination management (`POST /api/set-out-dir` loopback-only + `%LOCALAPPDATA%\LANBeam\config.json` persistence when `--out` is omitted), upfront disk/FAT32 validation (`POST /api/preflight-upload` returning `507` before byte 1), small-file batch upload (`PUT /api/upload-bundle` for `< 256 KiB` batches), `PUT /api/upload-raw` (`DefaultBodyLimit::disable()`, `Content-Length` pre-check, `.lanbeam.part` cleanup on error/abort), streaming STORE-mode **ZIP64** `GET /api/download-zip` (`crc32fast`, supporting `>4 GiB` archives/files), **Save All to Folder...** (`window.showDirectoryPicker`), 1-click **Test Speed** (`POST /api/bench-peer`, loopback-only), `spawn_blocking` file listing (`/api/files`), RFC 5987 UTF-8 `/api/files/{*name}` downloads, loopback-restricted Pairing PIN / `POST /api/pick-path` / `DELETE /api/files/{*name}` / `POST /api/send-peer` / `POST /api/open-folder`, WebSocket `/ws` live progress, LAN-prioritized SVG QR codes, and `/download/lanbeam.exe`.
