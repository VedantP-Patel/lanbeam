<#
.SYNOPSIS
    Configures a Windows PC for direct PC-to-PC Ethernet file transfers (169.254.x.x APIPA).
.DESCRIPTION
    Sets any active 169.254.x.x Ethernet adapter to the 'Private' network profile and adds
    Windows Defender Firewall rules allowing LANBeam UDP discovery (53318), QUIC (53319),
    and Web UI (8080) traffic. Run as Administrator only if discovery is blocked.
#>
param(
    [string]$ExePath = ""
)

$isAdmin = ([Security.Principal.WindowsPrincipal] [Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
    [Security.Principal.WindowsBuiltInRole]::Administrator
)
if (-not $isAdmin) {
    Write-Host "ERROR: Please run this script from an Administrator PowerShell." -ForegroundColor Red
    exit 1
}

if ([string]::IsNullOrWhiteSpace($ExePath)) {
    $candidates = @(
        "$PSScriptRoot\..\dist\lanbeam-windows-x64.exe",
        "$PSScriptRoot\..\target\release\lanbeam.exe"
    )
    $ExePath = ($candidates | Where-Object { Test-Path $_ } | Select-Object -First 1)
}

Write-Host "Checking for 169.254.x.x (Direct Ethernet APIPA) adapters..." -ForegroundColor Cyan
$linkLocal = Get-NetIPAddress -AddressFamily IPv4 | Where-Object { $_.IPAddress -like "169.254.*" -and $_.AddressState -eq "Preferred" }

if (-not $linkLocal) {
    Write-Host "No active 169.254.x.x adapter found. Plug in the Ethernet cable and wait 3-5 seconds." -ForegroundColor Yellow
} else {
    foreach ($addr in $linkLocal) {
        Write-Host "Setting adapter '$($addr.InterfaceAlias)' ($($addr.IPAddress)) to Private profile..." -ForegroundColor Green
        Set-NetConnectionProfile -InterfaceIndex $addr.InterfaceIndex -NetworkCategory Private
        Set-NetIPInterface -InterfaceIndex $addr.InterfaceIndex -InterfaceMetric 10
    }
}

Write-Host "Adding Windows Firewall rules for LANBeam..." -ForegroundColor Cyan
$rules = @(
    @{ Name = "LANBeam-Discovery-UDP"; Protocol = "UDP"; LocalPort = "53318" },
    @{ Name = "LANBeam-QUIC-UDP"; Protocol = "UDP"; LocalPort = "53319" },
    @{ Name = "LANBeam-WebUI-TCP"; Protocol = "TCP"; LocalPort = "8080-8099" }
)
foreach ($r in $rules) {
    Get-NetFirewallRule -DisplayName $r.Name -ErrorAction SilentlyContinue | Remove-NetFirewallRule
    New-NetFirewallRule -DisplayName $r.Name -Direction Inbound -Protocol $r.Protocol -LocalPort $r.LocalPort -Action Allow -Profile Private,Public | Out-Null
}

if ($ExePath -and (Test-Path $ExePath)) {
    $resolved = (Resolve-Path $ExePath).Path
    Get-NetFirewallRule -DisplayName "LANBeam-Executable" -ErrorAction SilentlyContinue | Remove-NetFirewallRule
    New-NetFirewallRule -DisplayName "LANBeam-Executable" -Direction Inbound -Program $resolved -Action Allow -Profile Private,Public | Out-Null
    Write-Host "Allowed executable: $resolved" -ForegroundColor Green
}

Write-Host "Done! Direct Ethernet LANBeam setup is complete." -ForegroundColor Green
