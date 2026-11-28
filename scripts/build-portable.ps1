<#
.SYNOPSIS
    Builds a standalone, statically-linked portable lanbeam-windows-x64.exe in dist/.
#>
$ErrorActionPreference = "Stop"
$root = Resolve-Path "$PSScriptRoot\.."
Push-Location $root
try {
    Write-Host "Building statically-linked release binary..." -ForegroundColor Cyan
    cargo build --release
    New-Item -ItemType Directory -Force -Path "$root\dist" | Out-Null
    Copy-Item "$root\target\release\lanbeam.exe" "$root\dist\lanbeam-windows-x64.exe" -Force
    $sizeMb = [math]::Round((Get-Item "$root\dist\lanbeam-windows-x64.exe").Length / 1MB, 2)
    Write-Host "Built portable binary: dist\lanbeam-windows-x64.exe ($sizeMb MB)" -ForegroundColor Green
} finally {
    Pop-Location
}
