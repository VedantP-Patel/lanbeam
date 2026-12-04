# LANBeam

**Zero-install, end-to-end encrypted, multi-gigabit direct LAN & Ethernet file transfer.**

LANBeam is a single standalone executable (`lanbeam.exe`) with **zero runtime dependencies** (no Rust, Node, Python, OpenSSL, or VC++ Redistributable required). It works over:
- **Direct PC-to-PC Ethernet cables** (`169.254.x.x` link-local APIPA — no router or internet needed)
- **Wi-Fi / Wired LAN**
- **Any Browser or Phone** via the embedded Web UI & QR code

---

## Quick Start (Fresh PC / Zero Setup)

Download the latest standalone binary from [GitHub Releases](https://github.com/VedantP-Patel/lanbeam/releases/latest) (`lanbeam-windows-x64.exe` for Windows, or build/download for Linux/macOS):

1. **Double-click `lanbeam-windows-x64.exe`** (or run `lanbeam web`).
   - It automatically starts the QUIC receiver + embedded Web UI and opens `http://127.0.0.1:8080` in your browser.
   - Choose your **Receive & Share Folder** in the Web UI (**Change Folder...** — saved automatically when `--out` is omitted) alongside live free space & FAT32 limit badges, drag-and-drop folders, use **Save All to Folder...** / ZIP64 **Download All (.zip)**, or run **Send (QUIC)** / 1-click **Test Speed** on discovered peer cards from `127.0.0.1`.
   - Plugging in a direct Ethernet cable *before or after* starting LANBeam is hot-detected within 3 seconds (`169.254.x.x`), with automatic fallback to LAN/Wi-Fi if a firewall blocks direct-link ports.
2. **On the other PC / Phone**:
   - **Option A (Zero Download)**: Open the displayed LAN / `169.254.x.x` URL or scan the QR code to drag-and-drop files & folders directly in the browser (remote-control endpoints `Send (QUIC)` and `Open Folder` are restricted to the host PC's `127.0.0.1` browser for security).
   - **Option B (Maximum Speed QUIC)**: Click **"Download Portable App (.exe)"** in the Web UI (or download from [GitHub Releases](https://github.com/VedantP-Patel/lanbeam/releases/latest)) to pull `lanbeam.exe` directly over the LAN.

---

## CLI Usage

```powershell
# 1. Start Receiver (shows pairing PIN, e.g. 482-915)
lanbeam receive --out D:\Received

# 2. Send a file or entire folder (auto-discovers Direct Ethernet 169.254.x.x first)
lanbeam send D:\MyFolder --pin 482-915

# 3. Send with custom streams/connections & BBR congestion control (auto: 6 conns >=64 MiB)
lanbeam send .\big-archive.iso --to 169.254.10.20 --streams 16 --conns 6 --cc bbr

# 4. Scan local NICs and active peers
lanbeam peers

# 5. Run a zero-disk multi-connection synthetic QUIC link speed benchmark (256 MiB across 6 conns)
lanbeam bench --mb 256 --conns 6 --pin 482-915
```

You can also **drag and drop any file or folder directly onto `lanbeam.exe`** in Windows Explorer to send it immediately.

---

## Key Features

- **Multi-Connection Striped QUIC (`lanbeam/5`)**: Negotiates `lanbeam/5` ALPN (with `lanbeam/4`, `lanbeam/3`, `lanbeam/2`, and `lanbeam/1` fallback), prioritizing hardware **AES-128-GCM** (`rustls`), automatically striping `>= 64 MiB` transfers across 6 parallel QUIC connections (`--conns` override) with on-demand UDP sockets (`0` extra sockets when `conns=1`), `skip_identical` (`--skip-identical` CLI / Web UI default) folder resume, RFC-safe `1200` initial MTU, automatic **Safe UDP (`--no-gso`)** + route fallback if Windows GSO/USO drops packets, `512 KiB` Cubic `initial_window`, zero-copy `Bytes::from_owner` buffer reuse, WinSock `SIO_UDP_CONNRESET` suppression, and Windows 1 ms timer resolution (`timeBeginPeriod(1)`).
- **Dual-Lane Engine**:
  - **Lane A (`>= 256 KiB`)**: Adaptive chunks up to `4 MiB` (`>= 256 MiB` files), NTFS `FileAllocationInfo` preallocation + sequential write reorder gate (zero out-of-order `ValidDataLength` stalls), **single-pass in-memory BLAKE3** (0 extra disk reads, `<50 ms` startup), immediate sender handle release per completed file, 3-strike LZ4 compression circuit-breaker, explicit `401` PIN / human-readable GiB/MiB disk-space / FAT32 rejection reasons over QUIC, and **zero-loss resumable `.lanbeam.part` + binary `.lanbeam.state`** bitfields.
  - **Lane B (`< 256 KiB`)**: Parallel Rayon-accelerated micro-bundles (`<= 4 MiB` / `<= 128` files) with single-handle timestamps to accelerate thousands of tiny files.
- **Role-Aware Web UI**: On `127.0.0.1`, features a top **Send Files or Folder to a Peer (Direct QUIC)** card with modern Windows Explorer `IFileOpenDialog` picker (`POST /api/pick-path`), non-blocking background indexing, Safe UDP option, skip-identical resume, and live `hh:mm:ss` ETAs; on the HTTP dropbox, offers a **Destination** selector (local folder vs discovered peers via Chrome Private Network Access headers), cross-mode **HTTP <-> QUIC skip-identical resume** (`X-Mtime-Secs` + NTFS cluster preallocation in `PUT /api/upload-raw`), dynamic **Receive & Share Folder** management (`%LOCALAPPDATA%\LANBeam\config.json`), upfront **Preflight Space / FAT32 Check** (`507`), batched `<256 KiB` uploads (`PUT /api/upload-bundle`), 4-way parallel large-file uploads with RAII `.part` abort cleanup, 4-way parallel **Save All to Folder...** + streaming ZIP64 **Download All (.zip)**, and 1-click **Test Speed**.
- **Security**: Ephemeral TLS 1.3 certificates pinned by SHA-256 fingerprint + **SPAKE2** mutual PIN authentication.
- **Windows Hardened**: `+crt-static` standalone binary, `\\?\` long-path support, reserved-name (`CON`, `NUL`, `AUX`) sanitization, Defender rename retry-with-backoff, sleep prevention, and FAT32 4 GiB / disk-space pre-checks.

---

## Documentation

- [Direct PC-to-PC Ethernet Setup Guide](docs/DIRECT_LAN_SETUP.md)
- [Wire Protocol & Architecture](docs/ARCHITECTURE.md)
- [Troubleshooting & Error Reference](docs/TROUBLESHOOTING.md)
- [Changelog](CHANGELOG.md)
