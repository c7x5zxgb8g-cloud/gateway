# SSH-Only Local Testing Tunnel for Claude Hub VPS (Windows PowerShell 5.1)
param(
    [string]$VpsHost = $env:CLAUDE_HUB_VPS_HOST
)

$ErrorActionPreference = "Continue"

$KeyPath = Join-Path $env:USERPROFILE ".ssh\id_ed25519"

if (-not $VpsHost) {
    Write-Error "Usage: .\start-ssh-tunnel.ps1 -VpsHost ubuntu@<YOUR_VPS_IP>  (or set `$env:CLAUDE_HUB_VPS_HOST)"
    exit 1
}

if (-not (Test-Path -LiteralPath $KeyPath)) {
    Write-Error "SSH private key not found: $KeyPath"
    exit 1
}

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host " Claude Hub SSH Tunnel (Loopback-Only Mode)" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host " Local Access URLs (once connected):"
Write-Host "   - Gateway Main UI / API : http://127.0.0.1:18880/" -ForegroundColor Green
Write-Host "   - Onboard Console (BFF) : http://127.0.0.1:18880/onboard/" -ForegroundColor Green
Write-Host "   - Direct BFF (18080)    : http://127.0.0.1:28080/"
Write-Host "   - Direct Gateway (8080) : http://127.0.0.1:28081/"
Write-Host "   - ACP-Ant Pool Panel    : http://127.0.0.1:18095/" -ForegroundColor Green
Write-Host " Press Ctrl+C to stop the tunnel."
Write-Host "============================================================" -ForegroundColor Cyan

while ($true) {
    $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    Write-Host "[$ts] Connecting SSH tunnel to $VpsHost ..." -ForegroundColor Yellow

    & ssh.exe `
        -N `
        -o ServerAliveInterval=15 `
        -o ServerAliveCountMax=3 `
        -o ExitOnForwardFailure=yes `
        -o ConnectTimeout=15 `
        -o StrictHostKeyChecking=no `
        -i $KeyPath `
        -L 127.0.0.1:18880:127.0.0.1:8880 `
        -L 127.0.0.1:28080:127.0.0.1:18080 `
        -L 127.0.0.1:28081:127.0.0.1:8080 `
        -L 127.0.0.1:18095:127.0.0.1:8095 `
        $VpsHost

    $exitCode = $LASTEXITCODE
    $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    Write-Host "[$ts] SSH tunnel exited (code=$exitCode). Reconnecting in 3s..." -ForegroundColor DarkYellow
    Start-Sleep -Seconds 3
}
