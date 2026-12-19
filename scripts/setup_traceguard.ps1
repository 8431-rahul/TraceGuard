<#
.SYNOPSIS
Reproducible local workspace initialization for TraceGuard (non-destructive, no global installs).
#>
param(
    [string]$ProjectRoot = (Split-Path -Parent $PSScriptRoot)
)

$ErrorActionPreference = "Stop"
Set-Location $ProjectRoot

Write-Host "=== TraceGuard Safe Setup ===" -ForegroundColor Cyan

$venvPy = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $venvPy)) {
    Write-Host "[ERROR] Missing project venv at $venvPy." -ForegroundColor Red
    Write-Host "Run manually: py -3.12 -m venv .venv ; .\.venv\Scripts\pip install -e .[dev]"
    exit 1
}

$initPy = @'
from traceguard.config.loader import load_config
from traceguard.metadata.database import initialize_database

cfg = load_config()
cfg.storage.ensure_directories()
initialize_database(cfg.storage.metadata_db)
print("[OK] Directories initialized and SQLite migrations applied cleanly at:", cfg.storage.metadata_db)
'@
$initPy | & $venvPy -
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

& (Join-Path $ProjectRoot "scripts\check_environment.ps1") -ProjectRoot $ProjectRoot
