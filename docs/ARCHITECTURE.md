# LANBeam Architecture & Wire Protocol

## 1. Multi-NIC Hot-Plug Discovery
- **Multicast Group**: `224.0.0.167:53318` (UDP).
- **Windows Multi-NIC Fix**: Instead of relying on `0.0.0.0` default-route multicast joins, `discovery.rs` enumerates every active non-loopback IPv4 interface via `if-addrs` every 3 seconds and joins/announces on **each** interface individually—ensuring `169.254.x.x` direct Ethernet links are always discovered alongside Wi-Fi.

## 2. Per-NIC QUIC Transport & Security
- **Per-Interface Server Binding**: Binds a `quinn::Endpoint` per active IPv4 NIC (with 8 MiB `SO_RCVBUF`/`SO_SNDBUF`) to avoid Windows `0.0.0.0` `IP_PKTINFO` `WSAEINVAL` (10022) errors.
- **Handshake (`Stream 0`)**:
  1. Ephemeral TLS 1.3 (`rustls` + `ring` AES-128-GCM) with SHA-256 certificate fingerprint pinning.
  2. **SPAKE2 (`Ed25519Group`)** mutual key agreement + BLAKE3 constant-time key confirmation tag.
  3. `TransferManifest` exchange (no pre-hashing stall; transfer starts in `<50 ms`).
  4. Receiver `ReceiverAcceptance` (disk-space & FAT32 checks, conflict resolution, and `.lanbeam.state` resume bitmap).

## 3. Dual-Lane Data Plane
- **Lane A (`0x01` — Large Files `>= 256 KiB`)**:
  - Header: `[1B lane][4B file_id][4B chunk_idx][1B compressed][32B chunk_blake3][4B payload_len]`
  - Sender uses a `ReadHandlePool` (`FILE_FLAG_SEQUENTIAL_SCAN`), reusable `BufferPool`, hashes chunks in-memory on the fly (`blake3`), and runs an adaptive 64 KiB `lz4_flex` probe across 16 default QUIC streams (`JoinSet` O(streams) memory).
  - Receiver pre-allocates `<file>.lanbeam.part`, writes via `FileHandlePool` (`seek_write` / `write_at` — zero shared cursor race and zero per-chunk `CreateFileW`), updates a compact `bincode` `ResumeBitfield` (flushed every 32 chunks / 2s and on `Drop`), calls `sync_all()` once at completion, and renames with AV lock retry.
- **Lane B (`0x02` — Small Files `< 256 KiB`)**:
  - Packs small files into compact 4 MiB micro-bundles (`[4B file_id][4B len][bytes]`) with bundle-level `BLAKE3` and optional `lz4_flex` compression.

## 4. Embedded Web UI & Self-Bootstrap
- `axum` + `rust-embed` serves `ui/` with `DefaultBodyLimit::disable()` on `PUT /api/upload-raw` (streaming `StreamReader` + `BufWriter` + safe conflict renaming), recursive `/api/files/{*name}` downloads, `POST /api/send-peer` (native QUIC send from Web UI), `POST /api/open-folder`, WebSocket `/ws` live progress, SVG QR codes, and `/download/lanbeam.exe` self-serving executable download.
