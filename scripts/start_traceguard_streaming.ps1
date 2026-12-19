<#
.SYNOPSIS
Start ONLY the project-scoped TraceGuard Kafka KRaft service (-p traceguard-kafka).
#>
param(
    [string]$ProjectRoot = (Split-Path -Parent $PSScriptRoot)
)

$ErrorActionPreference = "Stop"
$composeFile = Join-Path $ProjectRoot "docker-compose.kafka.yml"
if (-not (Test-Path $composeFile)) {
    Write-Error "Missing compose file: $composeFile"
    exit 1
}

Write-Host "Starting ONLY project 'traceguard-kafka' (leaving all other Docker projects untouched)..." -ForegroundColor Cyan
docker compose --profile streaming -p traceguard-kafka -f $composeFile up -d
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$venvCli = Join-Path $ProjectRoot ".venv\Scripts\traceguard.exe"
if (Test-Path $venvCli) {
    Start-Sleep -Seconds 3
    & $venvCli streaming topics-init
}
