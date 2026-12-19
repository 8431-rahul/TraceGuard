<#
.SYNOPSIS
Run TraceGuard unified health checks across all 14 subsystems without auto-starting external services.
#>
param(
    [string]$ProjectRoot = (Split-Path -Parent $PSScriptRoot),
    [switch]$Json
)

$ErrorActionPreference = "Stop"
Set-Location $ProjectRoot
$cli = Join-Path $ProjectRoot ".venv\Scripts\traceguard.exe"
if ($Json) {
    & $cli health --json
} else {
    & $cli health
}
exit $LASTEXITCODE
