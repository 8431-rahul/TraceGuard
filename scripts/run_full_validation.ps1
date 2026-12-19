<#
.SYNOPSIS
Run TraceGuard validation suite: Ruff lint, offline tests, optional live Spark/Kafka tests, & AppTest.
#>
param(
    [string]$ProjectRoot = (Split-Path -Parent $PSScriptRoot),
    [switch]$IncludeSparkAndLiveKafka
)

$ErrorActionPreference = "Stop"
Set-Location $ProjectRoot

$ruff = Join-Path $ProjectRoot ".venv\Scripts\ruff.exe"
$pytest = Join-Path $ProjectRoot ".venv\Scripts\pytest.exe"
$py = Join-Path $ProjectRoot ".venv\Scripts\python.exe"

Write-Host "1/3 Running Ruff lint..." -ForegroundColor Cyan
& $ruff check src tests scripts
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "2/3 Running Pytest..." -ForegroundColor Cyan
if ($IncludeSparkAndLiveKafka) {
    & $pytest -v
} else {
    & $pytest -m "not spark and not kafka_live and not ollama_live" -v
}
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "3/3 Running Streamlit AppTest check..." -ForegroundColor Cyan
$appPy = @'
from pyspark.sql import SparkSession
from streamlit.testing.v1 import AppTest
at = AppTest.from_file("src/traceguard/dashboard/app.py", default_timeout=60)
at.run()
assert len(at.exception) == 0, f"Dashboard exceptions: {at.exception}"
assert SparkSession.getActiveSession() is None
print("AppTest PASSED (0 exceptions, active SparkSession=None)")
'@
$appPy | & $py -
exit $LASTEXITCODE
