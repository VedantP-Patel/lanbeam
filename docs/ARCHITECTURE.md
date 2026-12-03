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
- **Per-Interface Server Binding + Hot-Plug Watcher**: Binds a `quinn::Endpoint` per active IPv4 NIC (with 8 MiB `SO_RCVBUF`/`SO_SNDBUF`) to avoid Windows `0.0.0.0` `IP_PKTINFO` `WSAEINVAL` (10022) errors. A 3-second NIC watcher dynamically binds new `Endpoint`s when an Ethernet cable is plugged in after startup and prunes removed NICs.
- **Route Fallback & Direct-IP Binding**: `connect_with_fallback()` tries each route from `candidate_routes()` with a 3.5s per-route timeout when multiple routes exist, and `infer_local_bind_ip()` binds direct `--to <IP>` connections to the matching local NIC rather than `0.0.0.0`.
- **Handshake (`Stream 0`)**:
  1. Ephemeral TLS 1.3 (`rustls` + `ring` AES-128-GCM) with SHA-256 certificate fingerprint pinning.
  2. **SPAKE2 (`Ed25519Group`)** mutual key agreement + BLAKE3 constant-time key confirmation tag.
  3. `TransferManifest` exchange (no pre-hashing stall; transfer starts in `<50 ms`).
  4. Receiver `ReceiverAcceptance` (disk-space accounting for resumed `.part` bytes, FAT32 checks, conflict resolution, and `.lanbeam.state` resume bitmap).

## 3. Dual-Lane Data Plane
- **Lane A (`0x01` — Large Files `>= 256 KiB`)**:
  - Header: `[1B lane][4B file_id][4B chunk_idx][1B compressed][32B chunk_blake3][4B payload_len]`
  - Sender uses a `ReadHandlePool` (`FILE_FLAG_SEQUENTIAL_SCAN`), reusable `BufferPool`, and offloads disk reads, `blake3` hashing, and adaptive 64 KiB `lz4_flex` probing into `spawn_blocking` across 16 default QUIC streams (`JoinSet` O(streams) memory).
  - Receiver validates wire payload bounds (`16 MiB` cap) and `chunk_idx < total_chunks`, offloads LZ4 decompression + BLAKE3 verification + `FileHandlePool` (`seek_write` / `write_at`) writes into `spawn_blocking`, updates a `bincode` `ResumeBitfield` (validated against `file_size`, `chunk_size`, `total_chunks`, and `mtime_secs`), and finalizes each file immediately upon its final chunk (`sync_all()`, AV-retry rename, `.state` cleanup).
  - Cancel-safe control-stream completion (`oneshot` reader + `ctrl_send.finish()`) avoids mid-frame cancellation and eliminates tail shutdown stalls.
- **Lane B (`0x02` — Small Files `< 256 KiB`)**:
  - Packs small files into compact 4 MiB micro-bundles (`[4B file_id][4B len][bytes]`) with bundle-level `BLAKE3` and optional `lz4_flex` compression, unpacked in `spawn_blocking` with strict bounds checks.

## 4. Embedded Web UI & Self-Bootstrap
- `axum` + `rust-embed` serves `ui/` with `DefaultBodyLimit::disable()` on `PUT /api/upload-raw` (streaming `StreamReader` + `BufWriter` + safe conflict renaming), `spawn_blocking` file listing (`/api/files`), recursive `/api/files/{*name}` downloads, loopback-restricted (`127.0.0.1` / `::1`) `POST /api/send-peer` and `POST /api/open-folder`, WebSocket `/ws` live progress & error reporting, LAN-prioritized SVG QR codes, and `/download/lanbeam.exe` self-serving executable download.
