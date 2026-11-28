# Direct PC-to-PC Ethernet Setup Guide (`169.254.x.x`)

You can transfer files at full Gigabit / 2.5GbE / 10GbE wire speed between two PCs using **just an Ethernet cable**—no router, switch, or internet required.

## 1. Connect the Cable
- Plug a standard Ethernet cable directly into both PCs (modern NICs support Auto-MDI-X, so no crossover cable is needed).
- Wait **3–5 seconds** for Windows/macOS/Linux to auto-assign link-local APIPA addresses (`169.254.x.x`).

## 2. Run LANBeam
- On **Receiver PC**: double-click `lanbeam.exe` (or run `lanbeam receive`).
- On **Sender PC**: run `lanbeam peers` to verify the `[Direct Ethernet 169.254]` interface appears, then run `lanbeam send <file_or_folder>`.
- LANBeam automatically prioritizes `169.254.x.x` over Wi-Fi when both are connected.

## 3. If Windows Firewall Blocks Discovery (Public Profile)
Windows classifies direct PC-to-PC cables as **Public** networks by default, which can block inbound UDP discovery (`53318`) or QUIC (`53319`).

- **No-Admin Workaround**: Open the Receiver's Web UI URL (`http://169.254.x.y:8080`) in the Sender's browser, OR connect directly with `lanbeam send <file> --to 169.254.x.y`. Outbound connections work without firewall changes.
- **Permanent Fix (Admin PowerShell)**:
  ```powershell
  powershell -ExecutionPolicy Bypass -File .\scripts\setup-direct-lan.ps1
  ```
