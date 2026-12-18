<#
.SYNOPSIS
    Starts slyn-sync in live Meesho Gate 2 Shadow Mode (read-only verification, zero live updateStock calls).
.DESCRIPTION
    Reads .env, sets SYSTEM_LAUNCH_AT_MS if unset, enforces MEESHO_BASE_URL=https://supplier.meesho.com
    and SHADOW_MODE=true, starts slyn-sync in Docker, hot-loads MEESHO_COOKIE_HEADER, bootstraps the
    Meesho catalog, runs one sync tick, and prints /health, /api/v1/inventory, and /api/v1/audit summaries.
#>
[CmdletBinding()]
param(
    [string]$EnvFile = ".env",
    [string]$BaseUrl = "http://127.0.0.1:8085"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$EnvPath = if ([System.IO.Path]::IsPathRooted($EnvFile)) { $EnvFile } else { Join-Path $RepoRoot $EnvFile }
$ComposeFile = Join-Path $RepoRoot "deploy\docker-compose.live-local.yml"

if (-not (Test-Path $EnvPath)) {
    throw "Missing $EnvPath. Copy .env.example to .env and set OMS_API_KEY and MEESHO_COOKIE_HEADER."
}

function Read-DotEnv([string]$Path) {
    $map = @{}
    foreach ($line in Get-Content $Path) {
        $trimmed = $line.Trim()
        if ($trimmed -eq "" -or $trimmed.StartsWith("#")) { continue }
        $idx = $trimmed.IndexOf("=")
        if ($idx -lt 1) { continue }
        $k = $trimmed.Substring(0, $idx).Trim()
        $v = $trimmed.Substring($idx + 1).Trim()
        if (($v.StartsWith('"') -and $v.EndsWith('"')) -or ($v.StartsWith("'") -and $v.EndsWith("'"))) {
            $v = $v.Substring(1, $v.Length - 2)
        }
        $map[$k] = $v
    }
    return $map
}

function Set-DotEnvValue([string]$Path, [string]$Key, [string]$Value) {
    $lines = @(Get-Content $Path)
    $updated = $false
    for ($i = 0; $i -lt $lines.Count; $i++) {
        if ($lines[$i] -match "^\s*$([regex]::Escape($Key))=") {
            $lines[$i] = "$Key=$Value"
            $updated = $true
            break
        }
    }
    if (-not $updated) {
        $lines += "$Key=$Value"
    }
    Set-Content -Path $Path -Value $lines -Encoding UTF8
}

$envMap = Read-DotEnv $EnvPath

if (-not $envMap.ContainsKey("OMS_API_KEY") -or [string]::IsNullOrWhiteSpace($envMap["OMS_API_KEY"])) {
    throw "OMS_API_KEY must be set in $EnvPath."
}
if (-not $envMap.ContainsKey("MEESHO_COOKIE_HEADER") -or [string]::IsNullOrWhiteSpace($envMap["MEESHO_COOKIE_HEADER"])) {
    throw "MEESHO_COOKIE_HEADER must be set in $EnvPath."
}

$launchMs = if ($envMap.ContainsKey("SYSTEM_LAUNCH_AT_MS")) { $envMap["SYSTEM_LAUNCH_AT_MS"] } else { "" }
if ([string]::IsNullOrWhiteSpace($launchMs) -or $launchMs -eq "0") {
    $launchMs = [string]([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds())
    Write-Host "Setting SYSTEM_LAUNCH_AT_MS=$launchMs in $EnvPath to ignore historical orders."
    Set-DotEnvValue -Path $EnvPath -Key "SYSTEM_LAUNCH_AT_MS" -Value $launchMs
}

Set-DotEnvValue -Path $EnvPath -Key "MEESHO_BASE_URL" -Value "https://supplier.meesho.com"
Set-DotEnvValue -Path $EnvPath -Key "SHADOW_MODE" -Value "true"

$DataDir = Join-Path $RepoRoot "data"
if (-not (Test-Path $DataDir)) {
    New-Item -ItemType Directory -Path $DataDir | Out-Null
}

Write-Host "Starting slyn-sync in Gate 2 Shadow Mode..."
docker compose -f $ComposeFile up --build -d --force-recreate
if ($LASTEXITCODE -ne 0) {
    throw "docker compose up failed with exit code $LASTEXITCODE"
}

Write-Host "Waiting for $BaseUrl/health..."
$healthy = $false
for ($i = 0; $i -lt 30; $i++) {
    try {
        $h = Invoke-RestMethod -Uri "$BaseUrl/health" -Method Get -TimeoutSec 3
        if ($h.status -eq "ok") {
            $healthy = $true
            break
        }
    } catch {
        Start-Sleep -Seconds 1
    }
}
if (-not $healthy) {
    throw "slyn-sync did not become healthy at $BaseUrl/health within 30s."
}

$headers = @{ "X-API-Key" = $envMap["OMS_API_KEY"] }

Write-Host "Hot-loading MEESHO_COOKIE_HEADER..."
$sessBody = @{ cookie_header = $envMap["MEESHO_COOKIE_HEADER"] } | ConvertTo-Json -Compress
$sessResp = Invoke-RestMethod -Uri "$BaseUrl/api/v1/channels/meesho/session" -Method Post -Headers $headers -ContentType "application/json" -Body $sessBody
Write-Host ("Session valid: {0}" -f $sessResp.meesho_session_valid)

Write-Host "Running one-click Meesho catalog bootstrap..."
$bootResp = Invoke-RestMethod -Uri "$BaseUrl/api/v1/channels/meesho/bootstrap" -Method Post -Headers $headers
Write-Host ("Bootstrap complete: total_seen={0} created={1} skipped={2}" -f $bootResp.total_seen, $bootResp.created, $bootResp.skipped)

Write-Host "Triggering immediate shadow sync tick..."
$syncResp = Invoke-RestMethod -Uri "$BaseUrl/api/v1/sync" -Method Post -Headers $headers

$healthResp = Invoke-RestMethod -Uri "$BaseUrl/health" -Method Get
$invResp = Invoke-RestMethod -Uri "$BaseUrl/api/v1/inventory" -Method Get -Headers $headers
$auditResp = Invoke-RestMethod -Uri "$BaseUrl/api/v1/audit" -Method Get -Headers $headers

$shadowLogs = @($auditResp.audit_logs | Where-Object { $_.event_type -eq "SHADOW_PUSH" })

Write-Host ""
Write-Host "================ GATE 2 SHADOW MODE SUMMARY ================"
Write-Host ("Health:        status={0} shadow_mode={1} meesho_session_valid={2} last_sync_at={3}" -f $healthResp.status, $healthResp.shadow_mode, $healthResp.meesho_session_valid, $healthResp.last_sync_at)
Write-Host ("Sync Tick:     orders_processed={0} pushed_count={1} drift_detected={2} shadow_mode={3}" -f $syncResp.orders_processed, $syncResp.pushed_count, $syncResp.drift_detected, $syncResp.shadow_mode)
Write-Host ("Mapped SKUs:   {0}" -f @($invResp.items).Count)
Write-Host ("Shadow Logs:   {0} SHADOW_PUSH entries (total audit_logs={1}, orders={2})" -f $shadowLogs.Count, @($auditResp.audit_logs).Count, @($auditResp.orders).Count)
if ($shadowLogs.Count -gt 0) {
    Write-Host "Latest SHADOW_PUSH entries:"
    $shadowLogs | Select-Object -First 5 | ForEach-Object {
        Write-Host ("  [{0}] product={1} details={2}" -f $_.ts, $_.product_id, $_.details_json)
    }
}
Write-Host "============================================================"
