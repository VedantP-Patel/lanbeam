# Changelog

## v0.5.2
### QUIC Diagnostics, Windows Safe UDP Auto-Recovery & Cross-Mode 200+ GB Resume
- **Real Inner `ConnectionError` Unwrapping & Explicit `401` PIN Errors**: Mapped Quinn's opaque `"connection lost"` stream errors (`ReadError::ConnectionLost`, `WriteError::ConnectionLost`, `ConnectionError`) via `map_quinn_connection_error()` to surface exact causes (`TimedOut` firewall/USO hints, `Reset`, `TransportError`, or `401` `AuthFailed`), while having the receiver explicitly close with `VarInt(401)` (`b"Invalid Pairing PIN"`) and broadcast receiver-side failure details.
- **RFC-Safe Initial MTU & Automatic Safe UDP Fallback (`--no-gso`)**: Switched `initial_mtu` from `1452` to `1200` and capped `MtuDiscoveryConfig::upper_bound` at `1472` on standard MTU `1500` links, added startup control-frame timeouts (`12s` PAKE / `25s` acceptance), and added automatic retry in Safe UDP mode (`enable_segmentation_offload(false)` bypassing Windows `UDP_SEND_MSG_SIZE` USO offloading, `conns = 1`, alternate route rotation) when a transient QUIC/UDP drop occurs (`--no-gso` CLI flag + **Safe UDP mode** UI toggle).
- **Non-Blocking Background Manifest Indexing**: `POST /api/send-peer` now returns `202 Accepted` immediately and runs `build_manifest()` inside background `spawn_blocking`, streaming indexing progress over `/ws`.
- **Cross-Mode HTTP <-> QUIC 200+ GB Resume & `FileAllocationInfo` Preallocation**: Extended `POST /api/preflight-upload` with `skip_paths` checking existing `(rel_path, size, mtime_secs)` entries (subtracting skipped bytes from free-space requirements), added contiguous NTFS cluster preallocation + `X-Mtime-Secs` preservation in `PUT /api/upload-raw` so HTTP and `lanbeam/5` QUIC seamlessly resume each other without `(1)` duplicates, and added real elapsed transfer speed reporting to `PUT /api/upload-bundle`.
- **Web UI Polish**: Cleared stale `"Indexing files..."` / byte labels when `/ws` reports an error and hid `0.0 MB/s (0.00 Gbps)` on instant completions.

## v0.5.1
### Protocol, WinSock & 200+ GB Resilience
- **`lanbeam/5` ALPN & Skip-Identical Resume**: Framed `(requested_conns: u8, skip_identical: bool)` after `manifest` (retaining `lanbeam/4..1` compatibility). When resuming an interrupted 200+ GB folder with `ConflictPolicy::Rename`, identical files already present at the destination (`size` + `mtime_secs`) are skipped without creating `(1)` duplicates or re-reading them.
- **WinSock `SIO_UDP_CONNRESET = FALSE` (`0x9800_000C`) Suppression**: Disabled Windows `WSAECONNRESET` (10054) ICMP Port Unreachable poisoning on both QUIC sockets (`create_tuned_udp_socket`) and discovery multicast sockets (`create_multicast_listener`), preventing transient peer restarts from starving high-speed QUIC endpoints.
- **Resource & Defender Resilience**: Immediately cleared cached sender `ReadHandlePool` file descriptors as soon as each file finishes reading chunks (`remaining_reads`), extended `rename_with_retry` Windows Defender AV backoff to `3.4s` (`[50, 100, 250, 500, 1000, 1500]` ms), and replaced unreadable raw-byte disk-space errors with human-readable GiB/MiB totals and deficit messages (`format_human_bytes`).
- **Double-Click Single-Instance Guard**: Launching `lanbeam.exe` with no arguments probes `127.0.0.1:8080/api/info` first and opens the existing session instead of spawning duplicate `8081/53320` instances.

### Web UI, Picker & Private Network Access
- **Role-Aware Host vs Remote UI**: On `127.0.0.1`, promoted a dedicated **Send Files or Folder to a Peer (Direct QUIC)** card at the top with inline peer selection, native Browse Folder/File buttons, PIN input, skip-identical resume toggle, async `spawn_blocking` manifest building, and live QUIC ETA (`hh:mm:ss`). On remote browsers, titled the dropzone **Send Files or Folders to `<hostname>`**.
- **HTTP Target Selector & Chrome PNA CORS**: Added a **Destination** selector (`This PC's Shared Folder` vs discovered peers) + `>= 4 GiB` local-staging warning on the HTTP dropbox, paired with scoped `Access-Control-Allow-Private-Network: true` + `Access-Control-Allow-Origin: *` middleware strictly on `/api/info`, `/api/preflight-upload`, `/api/upload-raw`, and `/api/upload-bundle`.
- **Modern Windows Explorer Folder Picker**: Replaced legacy WinForms `FolderBrowserDialog` in `POST /api/pick-path` with Win32 COM `IFileOpenDialog` (`FOS_PICKFOLDERS | FOS_FORCEFILESYSTEM | FOS_PATHMUSTEXIST`) and retained `FolderBrowserDialog` as an automatic fallback.

## v0.5.0
### Speed & Protocol Breakthroughs
- **TLS 1.3 AES-128-GCM Cipher Prioritization**: Configured custom `rustls` `CryptoProvider` ordering `TLS13_AES_128_GCM_SHA256` ahead of AES-256-GCM to save 4 AES rounds per QUIC packet.
- **On-Demand 6-Connection `lanbeam/4` Striping & `512 KiB` Initial Window**: Raised `CubicConfig::initial_window` to `512 KiB`, lowered `initial_rtt` to `2 ms`, raised `ack_eliciting_threshold` to `16` and `packet_threshold` to `6`, bumped auto `--conns` to `6` for `>= 64 MiB` / `bench`, and skipped binding extra UDP sockets entirely when `conns == 1`.
- **Zero-Copy Pooled Buffers & Anti-Contention Hashing**: Replaced `Bytes::from` allocation leaks with `Bytes::from_owner(PooledChunkBuf)` returning `4 MiB` buffers cleanly to `BufferPool` on ACK drop, and avoided nested Rayon thread-pool contention across parallel workers.
- **NTFS `FileAllocationInfo` + Sequential Reorder Gate**: Preallocated clusters via Win32 `SetFileInformationByHandle(FileAllocationInfo = 5)` keeping `EOF = VDL = 0`, paired with a bounded per-file `SeqWriteReorderer` so out-of-order multi-connection chunks drain sequentially without NTFS `ValidDataLength` zero-fill stalls.
- **Multi-File Micro-Bundle Acceleration**: Capped micro-bundles at `128` files (`MICRO_BUNDLE_MAX_FILES`), offloaded directory prep with `HashSet` deduplication into `spawn_blocking`, parallelized small-file reads and disk writes with Rayon, and applied mtimes directly on open handles via `apply_mtime_on_handle`.

### Web Server & UI Hardening
- Added RAII `PartFileCleanupGuard` in `PUT /api/upload-raw` to delete `.lanbeam.part` cleanly on client abort, fixed intra-bundle duplicate path collisions + added Rayon parallel writes in `PUT /api/upload-bundle`, and added write-permission probing in `POST /api/set-out-dir`.
- Upgraded **Save All to Folder...** to 4-worker parallel streaming with cached directory handles, added live file search filtering (`#fileFilterInput`) + 300-row DOM cap + total size summary, added session PIN caching, `Escape`/`Enter` modal controls, and responsive mobile layout polish.

## v0.4.0
### Speed & Protocol Upgrades
- **Multi-Connection Striped QUIC (`lanbeam/3` & `lanbeam/bench-v2`)**: Automatically stripes `>= 64 MiB` transfers (and `lanbeam bench`, configurable via `--conns`) across 4 parallel QUIC connections with session token handoff and optional ephemeral `extra_ports` fallback, while maintaining backwards compatibility with `lanbeam/2` and `lanbeam/1` peers.
- **Zero-Copy & Parallel CPU Pipeline**: Replaced synchronous `write_all` + buffer copies with `SendStream::write_all_chunks(Bytes)`, switched `>= 512 KiB` BLAKE3 hashing to parallel Rayon tree hashing (`blake3::Hasher::update_rayon`), and lowered the `4 MiB` adaptive chunk threshold from `1 GiB` to `256 MiB`.

### Folder Selection, Upfront Disk/FAT32 Preflight & Web UI
- **Dynamic Receive & Share Folder Selector**: Added loopback-only `POST /api/set-out-dir` backed by shared `Arc<RwLock<PathBuf>>` state and `%LOCALAPPDATA%\LANBeam\config.json` persistence when `--out` is omitted on CLI, plus **Change Folder...**, live free space, and FAT32 warning badges in the Web UI.
- **Upfront Space & FAT32 Enforcement Everywhere**: Native QUIC now transmits exact `InsufficientSpace` / `Fat32LimitExceeded` rejection reasons over control stream; Web UI validates total & per-file sizes via `POST /api/preflight-upload` (`507 Insufficient Storage`) before uploading byte 1; and `PUT /api/upload-raw` enforces `Content-Length` pre-checks with automatic `.lanbeam.part` cleanup on error/abort.
- **Small-File Bundle Upload, ZIP64 & Browser Folder Save**: Added packed binary `PUT /api/upload-bundle` for `< 256 KiB` browser uploads, full **ZIP64** streaming in `GET /api/download-zip`, **Save All to Folder...** (`window.showDirectoryPicker` on `127.0.0.1` / HTTPS), and 1-click **Test Speed** (`POST /api/bench-peer`) on peer cards.

## v0.3.0
### Performance & Architecture
- **Persistent Pipelined QUIC Data Plane (`lanbeam/2`)**: Added dual-ALPN negotiation (`lanbeam/2` with `lanbeam/1` fallback) replacing per-chunk `open_bi()` + synchronous ACK stalls with persistent bidirectional worker streams, 4-deep sliding-window pipelining, and ordered chunk dispatch to eliminate Windows NTFS `ValidDataLength` out-of-order zero-fill amplification.
- **LAN Transport Tuning**: Configured `initial_mtu(1452)`, `MtuDiscoveryConfig` (`upper_bound(8942)` for Jumbo Frames), `initial_rtt(5ms)`, `AckFrequencyConfig` (`threshold=8`, `max_ack_delay=2ms`), `32 MiB` stream receive windows, `128 MiB` connection windows, and up to `16 MiB` UDP socket buffers.
- **Compression Circuit-Breaker**: Added a 3-strike per-file LZ4 circuit-breaker and expanded pre-compressed format detection (`iso`, `gif`, `opus`, `apk`, `docx`, `sqlite`, etc.) to skip wasted probes on binary/media files.
- **Built-in Synthetic Link Benchmark (`lanbeam bench`)**: Added `lanbeam bench` (`lanbeam/bench-v1` ALPN) to test raw Direct Ethernet vs Wi-Fi QUIC throughput with SPAKE2 auth and zero disk writes, plus transfer speed/Gbps summaries after `lanbeam send`.
- **Self-Host Filtering**: Added `DiscoveredPeer::is_self_host()` so running `lanbeam web` in the background no longer hijacks `lanbeam send` peer selection.

### Web UI & HTTP Upgrades
- **Host Pairing PIN Badge & Native Send Modal**: Exposed the Pairing PIN on `127.0.0.1` Web UI only, replaced `window.prompt()` with an in-page Send modal backed by loopback-only `POST /api/pick-path`, and added loopback-only `DELETE /api/files/{*name}`.
- **4-Way Parallel Browser Uploads & Cancel**: Upgraded browser uploads to 4 concurrent workers with aggregate `MB/s`, `Gbps`, `ETA`, cancel support, and size-adaptive server `BufWriter`.
- **Streaming `.zip` Folder Download**: Added zero-compression streaming `GET /api/download-zip` (`crc32fast`) for 1-click folder downloads and fixed RFC 5987 UTF-8 `Content-Disposition` filenames.
- **HTTP LAN Clipboard Fallback**: Added `textarea` + `execCommand('copy')` fallback so Quick Text / Clipboard Beam `Copy` works over non-HTTPS LAN origins (`http://169.254.x.x:8080`).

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
