<#
.SYNOPSIS
    Configures a Windows PC for direct PC-to-PC Ethernet file transfers (169.254.x.x APIPA).
.DESCRIPTION
    Sets any active 169.254.x.x Ethernet adapter to the 'Private' network profile and adds
    Windows Defender Firewall rules allowing LANBeam UDP discovery (53318), QUIC (53319),
    and Web UI (8080) traffic. Run as Administrator only if discovery is blocked.
#>
param(
    [string]$ExePath = "$PSScriptRoot\..\target\release\lanbeam.exe"
)

Write-Host "Checking for 169.254.x.x (Direct Ethernet APIPA) adapters..." -ForegroundColor Cyan
$linkLocal = Get-NetIPAddress -AddressFamily IPv4 | Where-Object { $_.IPAddress -like "169.254.*" }

if (-not $linkLocal) {
    Write-Host "No 169.254.x.x adapter found. Plug in the Ethernet cable and wait 3-5 seconds." -ForegroundColor Yellow
} else {
    foreach ($addr in $linkLocal) {
        Write-Host "Setting adapter '$($addr.InterfaceAlias)' ($($addr.IPAddress)) to Private profile..." -ForegroundColor Green
        Set-NetConnectionProfile -InterfaceIndex $addr.InterfaceIndex -NetworkCategory Private -ErrorAction SilentlyContinue
        Set-NetIPInterface -InterfaceIndex $addr.InterfaceIndex -InterfaceMetric 10 -ErrorAction SilentlyContinue
    }
}

Write-Host "Adding Windows Firewall rules for LANBeam..." -ForegroundColor Cyan
New-NetFirewallRule -DisplayName "LANBeam-Discovery-UDP" -Direction Inbound -Protocol UDP -LocalPort 53318 -Action Allow -Profile Private,Public -ErrorAction SilentlyContinue | Out-Null
New-NetFirewallRule -DisplayName "LANBeam-QUIC-UDP" -Direction Inbound -Protocol UDP -LocalPort 53319 -Action Allow -Profile Private,Public -ErrorAction SilentlyContinue | Out-Null
New-NetFirewallRule -DisplayName "LANBeam-WebUI-TCP" -Direction Inbound -Protocol TCP -LocalPort 8080-8099 -Action Allow -Profile Private,Public -ErrorAction SilentlyContinue | Out-Null

if (Test-Path $ExePath) {
    $resolved = (Resolve-Path $ExePath).Path
    New-NetFirewallRule -DisplayName "LANBeam-Executable" -Direction Inbound -Program $resolved -Action Allow -Profile Private,Public -ErrorAction SilentlyContinue | Out-Null
    Write-Host "Allowed executable: $resolved" -ForegroundColor Green
}

Write-Host "Done! Direct Ethernet LANBeam setup is complete." -ForegroundColor Green
