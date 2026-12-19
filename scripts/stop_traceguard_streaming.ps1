<#
.SYNOPSIS
Stop ONLY the project-scoped TraceGuard Kafka KRaft service (-p traceguard-kafka) preserving volumes.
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

Write-Host "Stopping ONLY project 'traceguard-kafka' (volumes and CSS AMS preserved)..." -ForegroundColor Yellow
docker compose -p traceguard-kafka -f $composeFile stop
exit $LASTEXITCODE
