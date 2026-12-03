# Direct PC-to-PC Ethernet Setup Guide (`169.254.x.x`)

You can transfer files at full Gigabit / 2.5GbE / 10GbE wire speed between two PCs using **just an Ethernet cable**—no router, switch, or internet required.

## 1. Connect the Cable
- Plug a standard Ethernet cable directly into both PCs (modern NICs support Auto-MDI-X, so no crossover cable is needed).
- Wait **3–5 seconds** for Windows/macOS/Linux to auto-assign link-local APIPA addresses (`169.254.x.x`).
- You can plug in the cable either **before or after** starting LANBeam—hot-plug discovery and QUIC listeners attach automatically within 3 seconds.

## 2. Run LANBeam (v0.2.0+)
- Ensure **both PCs** are running **LANBeam v0.2.0+** (downloaded from [GitHub Releases](https://github.com/VedantP-Patel/lanbeam/releases/latest) or via `/download/lanbeam.exe` in the Web UI).
- On **Receiver PC**: double-click `lanbeam-windows-x64.exe` (or run `lanbeam receive`).
- On **Sender PC**: run `lanbeam peers` to verify the `[Direct Ethernet 169.254]` interface appears, then run `lanbeam send <file_or_folder>` (or click **Send (QUIC)** from the host PC's `http://127.0.0.1:8080` Web UI).
- LANBeam automatically prioritizes `169.254.x.x` over Wi-Fi when both are connected, and automatically falls back to Wi-Fi/LAN if a firewall blocks the direct Ethernet link.

## 3. If Windows Firewall Blocks Discovery (Public Profile)
Windows classifies direct PC-to-PC cables as **Public** networks by default, which can block inbound UDP discovery (`53318`) or QUIC (`53319`).

- **No-Admin Workaround**: Open the Receiver's Web UI URL (`http://169.254.x.y:8080`) in the Sender's browser, OR connect directly with `lanbeam send <file> --to 169.254.x.y`. Outbound connections work without firewall changes.
- **Permanent Fix (Elevated Admin PowerShell)**:
  ```powershell
  powershell -ExecutionPolicy Bypass -File .\scripts\setup-direct-lan.ps1
  ```
