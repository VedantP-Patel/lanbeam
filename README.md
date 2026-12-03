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
   - From the **host browser (`127.0.0.1`)**, use **Send (QUIC)** on any discovered peer card to push local files/folders at full QUIC speed, **Open Folder** to view received files, or drag-and-drop folders directly in the browser.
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

# 3. Send to a specific IP with 16 parallel QUIC streams & BBR congestion control
lanbeam send .\big-archive.iso --to 169.254.10.20 --streams 16 --cc bbr

# 4. Scan local NICs and active peers
lanbeam peers

# 5. Run a zero-disk synthetic QUIC link speed benchmark (256 MiB)
lanbeam bench --mb 256 --pin 482-915
```

You can also **drag and drop any file or folder directly onto `lanbeam.exe`** in Windows Explorer to send it immediately.

---

## Key Features

- **QUIC (`quinn`) Persistent Pipelined Streams (`lanbeam/2`)**: Negotiates `lanbeam/2` ALPN (with `lanbeam/1` fallback), opens persistent bidirectional worker streams with 4-deep sliding-window pipelining, `16 MiB` UDP buffers, `128 MiB` flow-control windows, `initial_mtu(1452)` / `initial_rtt(5ms)`, `AckFrequencyConfig`, and Windows 1 ms timer resolution (`timeBeginPeriod(1)`).
- **Dual-Lane Engine**:
  - **Lane A (`>= 256 KiB`)**: Ordered chunk dispatch (avoiding NTFS `ValidDataLength` zero-fill write amplification), **single-pass in-memory BLAKE3** (0 extra disk reads, `<50 ms` startup), 3-strike LZ4 compression circuit-breaker, pooled sender/receiver file handles & chunk buffers, and **zero-loss resumable `.lanbeam.part` + binary `.lanbeam.state`** bitfields.
  - **Lane B (`< 256 KiB`)**: Packs thousands of small files into compact micro-bundles to eliminate per-file syscall overhead.
- **Web UI**: In-page QUIC Send modal with native Windows file/folder picker + host-only Pairing PIN badge (`127.0.0.1`), 4-way parallel browser uploads with cancel, 1-click streaming `.zip` folder downloads (`/api/download-zip`), and cross-origin clipboard copy.
- **Security**: Ephemeral TLS 1.3 certificates pinned by SHA-256 fingerprint + **SPAKE2** mutual PIN authentication.
- **Windows Hardened**: `+crt-static` standalone binary, `\\?\` long-path support, reserved-name (`CON`, `NUL`, `AUX`) sanitization, Defender rename retry-with-backoff, sleep prevention, and FAT32 4 GiB / disk-space pre-checks.

---

## Documentation

- [Direct PC-to-PC Ethernet Setup Guide](docs/DIRECT_LAN_SETUP.md)
- [Wire Protocol & Architecture](docs/ARCHITECTURE.md)
- [Troubleshooting & Error Reference](docs/TROUBLESHOOTING.md)
- [Changelog](CHANGELOG.md)
