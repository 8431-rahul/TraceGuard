<#
.SYNOPSIS
Validate local TraceGuard prerequisites without installing global packages or starting services.
#>
param(
    [string]$ProjectRoot = (Split-Path -Parent $PSScriptRoot)
)

$ErrorActionPreference = "Stop"
Set-Location $ProjectRoot

Write-Host "=== TraceGuard Environment Check ===" -ForegroundColor Cyan

$venvPy = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $venvPy)) {
    Write-Host "[MISSING] .venv Python not found at $venvPy. Create venv: py -3.12 -m venv .venv" -ForegroundColor Red
    exit 1
}
Write-Host "[OK] Python venv: $(& $venvPy --version)"

$pyCheck = @'
from traceguard.config.loader import load_config
from traceguard.spark_engine.runtime import inspect_spark_runtime_status
from traceguard.streaming.topics import is_broker_reachable
from traceguard.ai.ollama_client import OllamaClient

cfg = load_config()
sp = inspect_spark_runtime_status(cfg)
j = sp["java"]
print(f"[JAVA] Available={j['available']} | Version={j['raw_version']} | JAVA_HOME={j['java_home']}")
print(f"[OK] Config loaded: pipelines={len(cfg.pipelines_config.pipelines)}, catalog={sp['catalog_name']}")
print(f"[SPARK] Ready={sp['ready']} | StreamingJARs={sp['streaming_jars_ready']} | BareFS={sp['bare_local_fs_jar_exists']} | IcebergJAR={sp['iceberg_jar_exists']}")
if sp["missing_prerequisites"]:
    print("[WARN] Missing Spark items:", sp["missing_prerequisites"])
print(f"[KAFKA] Broker 127.0.0.1:9092 reachable={is_broker_reachable(cfg)}")
try:
    st = OllamaClient(cfg.ai_config.ollama).check_status()
    print(f"[OLLAMA] Available={st.available} | Models={st.installed_models}")
except Exception as exc:
    print(f"[OLLAMA] Unavailable ({exc})")
'@
$pyCheck | & $venvPy -
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
