# TraceGuard — Operations Runbook

## 1. Routine Operations Commands

```powershell
# 1. Inspect 14-subsystem health (non-intrusive)
.\.venv\Scripts\traceguard.exe health

# 2. Generate demo CSVs & execute batch pipelines (Bronze -> Silver -> Gold)
.\.venv\Scripts\traceguard.exe init-demo-data
.\.venv\Scripts\traceguard.exe run-all

# 3. ML Anomaly Detection & Governance
.\.venv\Scripts\traceguard.exe ml generate-history
.\.venv\Scripts\traceguard.exe ml train
.\.venv\Scripts\traceguard.exe ml detect --source live

# 4. Lakehouse Batch & Streaming Validation
.\.venv\Scripts\traceguard.exe spark validate
.\.venv\Scripts\traceguard.exe spark streaming validate
.\.venv\Scripts\traceguard.exe spark streaming status
.\.venv\Scripts\traceguard.exe spark streaming run --available-now
```

## 2. Docker & Kafka Lifecycle (Strict Isolation)

Always run from `<repo-root>` with `-p traceguard-kafka -f docker-compose.kafka.yml` (or use `.\scripts\start_traceguard_streaming.ps1` / `.\scripts\stop_traceguard_streaming.ps1`):
```powershell
docker compose --profile streaming -p traceguard-kafka -f docker-compose.kafka.yml up -d
docker compose --profile streaming -p traceguard-kafka -f docker-compose.kafka.yml stop
```
Never run `docker system prune`, `docker volume prune`, or `down -v`. Verify `css_ams_web` and `css_ams_db` stay unaffected via `docker ps -a`.

## 3. Incident Investigation & Recovery Workflow

1. Identify open incidents: `.\.venv\Scripts\traceguard.exe list-incidents`
2. Inspect lineage downstream impact: `.\.venv\Scripts\traceguard.exe lineage impact <incident-id>`
3. Investigate via local AI (optional, ensure Spark is inactive): `.\.venv\Scripts\traceguard.exe ai investigate <incident-id>`
4. Create & preview recovery plan:
   ```powershell
   .\.venv\Scripts\traceguard.exe recovery plan <incident-id> --action REPLAY_FROM_RAW --pipeline orders_ingestion
   .\.venv\Scripts\traceguard.exe recovery dry-run <plan-id>
   ```
5. Explicitly approve and execute:
   ```powershell
   .\.venv\Scripts\traceguard.exe recovery approve <plan-id> --operator sre_oncall --phrase "APPROVE PLAN <plan-id>"
   .\.venv\Scripts\traceguard.exe recovery execute <plan-id> --operator sre_oncall
   ```

## 4. Backup & Restoration

- **Operational SQLite DB**: `data/metadata/traceguard.db` runs in WAL mode. Back up safely using SQLite online backup (`sqlite3 data/metadata/traceguard.db ".backup data/backups/traceguard_backup.db"`) when no recovery/streaming transaction is active.
- **Iceberg Lakehouse Tables**: Every commit writes immutable metadata snapshots under `data/lakehouse/warehouse/`. Rollback or historical inspection is non-destructive via `traceguard spark time-travel --table gold.daily_revenue --snapshot-id <id>`.
- **Recovery Version Vault**: `data/recovery/artifacts/` and `data/recovery/backups/` retain pre-recovery snapshots and validated Parquet artifacts.
