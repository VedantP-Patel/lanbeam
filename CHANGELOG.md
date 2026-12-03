# Changelog

## v0.2.0
### Fixed
- **Windows Direct Ethernet (`169.254.x.x`) Discovery**: Enabled `if-addrs` `link-local` feature so Windows APIPA interfaces are no longer filtered out, added `IfOperStatus::Up` filtering, set `IP_MULTICAST_IF` (`set_multicast_if_v4`) on per-NIC discovery sockets, and added directed subnet broadcast + hot-unplug multicast membership cleanup.
- **Hot-Plug QUIC Endpoints & Route Fallback**: `start_quic_servers()` now watches for newly connected NICs every 3 seconds and binds QUIC endpoints dynamically; `connect_with_fallback()` tries Direct Ethernet first (3.5s timeout) and falls back to same-subnet LAN automatically.
- **Windows Extended Paths & Manifest Safety**: Lexically normalized `.`, `..`, and `/` inside `to_extended_path()`, fixed UTF-8 multi-byte panics in `sanitize_segment()`, resolved `.` directory names in `build_manifest()`, and accounted for existing `.lanbeam.part` sizes in disk-space checks.
- **Data Plane & Shutdown Reliability**: Eliminated the 2-second tail stall on transfer completion (`ctrl_send.finish()`), fixed non-cancel-safe control reading inside `tokio::select!`, bounded untrusted chunk/bundle wire sizes (`16 MiB`) and chunk indices, and fixed per-file immediate finalization and session throughput reporting.
- **Web UI Fixes**: Fixed broken inline `onclick` quoting on `Send (QUIC)` and `Copy`, guarded port-0 peer actions, and surfaced QUIC send/upload errors over WebSocket `/ws`.

### Security & Architecture
- Offloaded sender/receiver BLAKE3 hashing, LZ4 compression/decompression, and Lane B micro-bundle disk writes to `spawn_blocking`.
- Restricted `POST /api/send-peer` and `POST /api/open-folder` to loopback (`127.0.0.1` / `::1`) clients only.
- Updated `run_receive` to handle incoming QUIC connections concurrently.
- Updated `.github/workflows/release.yml` to automatically publish cross-platform binaries to GitHub Releases on `v*` tags.

## v0.1.0
- Initial release: QUIC dual-lane file transfer, SPAKE2 PIN auth, multi-NIC discovery, and embedded Web UI.
