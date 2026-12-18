<#
.SYNOPSIS
    Enables Gate 3 live canary mode for a single SKU or product_id and verifies a controlled +1 / -1 live push.
.EXAMPLE
    .\scripts\gate3_canary.ps1 -TargetSku "meesho:614352999:1153613647:3"
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [string]$TargetSku,

    [string]$EnvFile = ".env",
    [string]$BaseUrl = "http://127.0.0.1:8085"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$EnvPath = if ([System.IO.Path]::IsPathRooted($EnvFile)) { $EnvFile } else { Join-Path $RepoRoot $EnvFile }
$ComposeFile = Join-Path $RepoRoot "deploy\docker-compose.live-local.yml"

if (-not (Test-Path $EnvPath)) {
    throw "Missing $EnvPath. Run scripts/gate2_shadow.ps1 first."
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
$headers = @{ "X-API-Key" = $envMap["OMS_API_KEY"] }

Write-Host "Updating $EnvPath -> SHADOW_MODE=false, CANARY_SKUS=$TargetSku"
Set-DotEnvValue -Path $EnvPath -Key "SHADOW_MODE" -Value "false"
Set-DotEnvValue -Path $EnvPath -Key "CANARY_SKUS" -Value $TargetSku

Write-Host "Recreating slyn-sync container with Gate 3 canary settings..."
docker compose -f $ComposeFile up -d --force-recreate
if ($LASTEXITCODE -ne 0) {
    throw "docker compose up failed with exit code $LASTEXITCODE"
}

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

$invResp = Invoke-RestMethod -Uri "$BaseUrl/api/v1/inventory" -Method Get -Headers $headers
$matched = $invResp.items | Where-Object {
    $_.product_id.Equals($TargetSku, [System.StringComparison]::OrdinalIgnoreCase) -or
    $_.norm_sku.Equals($TargetSku, [System.StringComparison]::OrdinalIgnoreCase)
} | Select-Object -First 1

if (-not $matched) {
    throw "Target '$TargetSku' not found in /api/v1/inventory. Run Gate 2 bootstrap first."
}
$productId = $matched.product_id
$ts = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()

Write-Host "Executing controlled +1 canary adjustment on $productId..."
$plusBody = @{
    product_id      = $productId
    delta           = 1
    reason          = "gate3_canary_plus1"
    idempotency_key = "canary-plus-$ts"
} | ConvertTo-Json -Compress
$plusResp = Invoke-RestMethod -Uri "$BaseUrl/api/v1/inventory/adjust" -Method Post -Headers $headers -ContentType "application/json" -Body $plusBody
Write-Host ("After +1: stock={0}" -f $plusResp.stock)

Start-Sleep -Seconds 1
$null = Invoke-RestMethod -Uri "$BaseUrl/api/v1/sync" -Method Post -Headers $headers

Write-Host "Executing controlled -1 canary rollback adjustment on $productId..."
$minusBody = @{
    product_id      = $productId
    delta           = -1
    reason          = "gate3_canary_minus1"
    idempotency_key = "canary-minus-$ts"
} | ConvertTo-Json -Compress
$minusResp = Invoke-RestMethod -Uri "$BaseUrl/api/v1/inventory/adjust" -Method Post -Headers $headers -ContentType "application/json" -Body $minusBody
Write-Host ("After -1: stock={0}" -f $minusResp.stock)

Start-Sleep -Seconds 1
$syncResp = Invoke-RestMethod -Uri "$BaseUrl/api/v1/sync" -Method Post -Headers $headers

$auditResp = Invoke-RestMethod -Uri "$BaseUrl/api/v1/audit" -Method Get -Headers $headers
$pushedEvents = @($auditResp.audit_logs | Where-Object {
    $_.event_type -eq "STOCK_PUSHED" -and $_.product_id -eq $productId -and $_.ts -ge $ts
})

if ($pushedEvents.Count -eq 0) {
    throw "Canary verification FAILED: no STOCK_PUSHED audit event found for $productId after $ts."
}

Write-Host ""
Write-Host "================ GATE 3 CANARY VERIFIED ================"
Write-Host ("Canary Product:  {0} (norm_sku={1})" -f $productId, $matched.norm_sku)
Write-Host ("Final Stock:     {0}" -f $minusResp.stock)
Write-Host ("Sync Summary:    orders_processed={0} pushed_count={1} shadow_mode={2}" -f $syncResp.orders_processed, $syncResp.pushed_count, $syncResp.shadow_mode)
Write-Host ("Live Push Logs:  {0} STOCK_PUSHED event(s) confirmed" -f $pushedEvents.Count)
$pushedEvents | ForEach-Object {
    Write-Host ("  [{0}] channel={1} details={2}" -f $_.ts, $_.channel, $_.details_json)
}
Write-Host "========================================================"
