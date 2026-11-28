# Troubleshooting & Error Reference

| Symptom / Error | Cause | Fix |
| :--- | :--- | :--- |
| **No peers discovered** | Direct Ethernet adapter is marked `Public` in Windows Firewall | Run `scripts\setup-direct-lan.ps1` as Admin, or pass `--to <peer-ip>` directly |
| **Browser upload > 2 MB fails** | Fixed in LANBeam (`DefaultBodyLimit::disable()` + `PUT /api/upload-raw`) | Ensure you are using LANBeam's built-in Web UI |
| **`File exceeds 4 GiB FAT32 limit`** | Destination USB/drive is formatted as FAT32 | Choose an NTFS, exFAT, APFS, or ext4 destination folder |
| **`Insufficient disk space`** | Target drive lacks space for the incoming batch | Free up disk space or choose another drive with `--out` |
| **Transfer interrupted mid-way** | Network cable unplugged or `Ctrl+C` pressed | Re-run the exact same `send` / `receive` command; `.lanbeam.part` + `.lanbeam.state` resume automatically |
| **Slow speed on Wi-Fi when Ethernet is plugged in** | Peer selected Wi-Fi IP | Run `lanbeam peers` to verify both PCs show `169.254.x.x`; LANBeam prefers `169.254.x.x` automatically |
