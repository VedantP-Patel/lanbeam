# Troubleshooting & Error Reference

| Symptom / Error | Cause | Fix |
| :--- | :--- | :--- |
| **Peer missing `169.254.x.x` (`Direct: []`)** | Peer PC is running an older `v0.1.0` build (or cable is still negotiating APIPA) | Update both PCs to **v0.2.0+** from GitHub Releases and wait 3–5 seconds after plugging in Ethernet |
| **No peers discovered** | Direct Ethernet adapter is marked `Public` in Windows Firewall | Run `scripts\setup-direct-lan.ps1` from an **Administrator** PowerShell, or pass `--to <peer-ip>` directly |
| **`setup-direct-lan.ps1` says Administrator required** | Script was launched from a non-elevated PowerShell | Right-click PowerShell -> *Run as Administrator* and re-run the script |
| **`403 Forbidden` on `Send (QUIC)` / `Open Folder`** | Accessing host-control actions from a remote PC's browser | Use `Send (QUIC)` and `Open Folder` from `http://127.0.0.1:8080` on the host PC; remote browsers can drag-and-drop upload or download files |
| **Browser upload > 2 MB fails** | Fixed in LANBeam (`DefaultBodyLimit::disable()` + `PUT /api/upload-raw`) | Ensure you are using LANBeam's built-in Web UI |
| **`File exceeds 4 GiB FAT32 limit`** | Destination USB/drive is formatted as FAT32 | Choose an NTFS, exFAT, APFS, or ext4 destination folder |
| **`Insufficient disk space`** (HTTP `507` or QUIC rejection) | Target drive lacks space for remaining un-transferred bytes | Free up disk space or pick a larger drive via **Change Folder...** in the Web UI or `--out` |
| **Want to pick where received/shared files go** | Running headless default `./lanbeam-received` | Use **Change Folder...** in the Web UI (`127.0.0.1`) or start with `lanbeam web --out D:\Folder` |
| **Browser Save All / Download `.zip` > 4 GB** | Large archive or folder download | Use **Download All (.zip)** (ZIP64 streaming) or **Save All to Folder...** on `http://127.0.0.1` |
| **Transfer interrupted mid-way** | Network cable unplugged or `Ctrl+C` pressed | Re-run the exact same `send` / `receive` command; `.lanbeam.part` + `.lanbeam.state` resume automatically |
| **Slow speed on Wi-Fi when Ethernet is plugged in** | Windows Firewall blocked `169.254.x.x:53319` so LANBeam fell back to Wi-Fi | Run `lanbeam peers` to verify both PCs show `169.254.x.x`, and run `setup-direct-lan.ps1` as Admin |
