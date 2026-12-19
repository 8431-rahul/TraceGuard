"""Parquet event archival with Hive-style partitioning & event_id deduplication."""

from __future__ import annotations

import json
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from traceguard.config.loader import TraceGuardConfig
from traceguard.streaming.models import _FORBIDDEN_PII_KEYS
from traceguard.streaming.outbox import StreamingMetadataRepository


class EventArchiveService:
    """Archives consumed operational metadata events to local partitioned Parquet files."""

    def __init__(
        self,
        config: TraceGuardConfig,
        *,
        repo: StreamingMetadataRepository | None = None,
    ) -> None:
        self.config = config
        self.repo = repo or StreamingMetadataRepository(config.storage.metadata_db)
        self.archive_root = config.storage.streaming_archive_dir

    def _sanitize_payload_json(self, raw_payload: dict[str, Any] | str) -> str:
        if isinstance(raw_payload, str):
            try:
                parsed = json.loads(raw_payload)
            except Exception:
                return "{}"
        else:
            parsed = dict(raw_payload)
        if not isinstance(parsed, dict):
            return "{}"
        clean = {
            k: v
            for k, v in parsed.items()
            if str(k).lower() not in _FORBIDDEN_PII_KEYS
        }
        return json.dumps(clean, sort_keys=True)

    def _event_date(self, event_timestamp: str) -> str:
        return str(event_timestamp)[:10] if len(str(event_timestamp)) >= 10 else "1970-01-01"

    def archive_pending_events(self, *, max_records: int | None = None) -> dict[str, Any]:
        """Write unarchived processed events into ``event_type=.../event_date=...`` Parquet."""
        if not self.config.streaming_config.archive.enabled:
            return {
                "status": "DISABLED",
                "archived_count": 0,
                "batches_written": 0,
                "files": [],
            }

        batch_limit = max_records or self.config.streaming_config.archive.batch_size
        pending = self.repo.list_unarchived_events(limit=batch_limit)
        if not pending:
            return {
                "status": "NO_PENDING_EVENTS",
                "archived_count": 0,
                "batches_written": 0,
                "files": [],
            }

        # Deduplicate in-memory by event_id across the fetched slice
        seen_ids: set[str] = set()
        grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        all_event_ids: list[str] = []

        for row in pending:
            eid = str(row["event_id"])
            if eid in seen_ids:
                continue
            seen_ids.add(eid)
            all_event_ids.append(eid)

            etype = str(row["event_type"])
            edate = self._event_date(str(row["event_timestamp"]))
            grouped[(etype, edate)].append(
                {
                    "event_id": eid,
                    "event_type": etype,
                    "event_version": str(row.get("event_version") or "1.0"),
                    "event_timestamp": str(row["event_timestamp"]),
                    "processing_timestamp": str(row["processing_timestamp"]),
                    "processing_latency_ms": float(row.get("processing_latency_ms") or 0.0),
                    "is_late_event": bool(row.get("is_late_event")),
                    "topic": str(row["topic"]),
                    "partition_id": int(row["partition_id"])
                    if row.get("partition_id") is not None
                    else -1,
                    "kafka_offset": int(row["kafka_offset"])
                    if row.get("kafka_offset") is not None
                    else -1,
                    "consumer_group": str(row["consumer_group"]),
                    "pipeline_name": str(row.get("pipeline_name") or ""),
                    "incident_id": str(row.get("incident_id") or ""),
                    "traceguard_run_id": str(row.get("traceguard_run_id") or ""),
                    "correlation_id": str(row.get("correlation_id") or ""),
                    "execution_provenance": str(
                        row.get("execution_provenance") or "OBSERVED_LOCAL_EXECUTION"
                    ),
                    "business_data_provenance": str(
                        row.get("business_data_provenance") or "SYNTHETIC_DEMO"
                    ),
                    "payload_json": self._sanitize_payload_json(row.get("payload") or {}),
                }
            )

        self.archive_root.mkdir(parents=True, exist_ok=True)
        written_files: list[str] = []

        for (etype, edate), records in sorted(grouped.items()):
            part_dir = self.archive_root / f"event_type={etype}" / f"event_date={edate}"
            part_dir.mkdir(parents=True, exist_ok=True)
            batch_id = f"arch-{uuid.uuid4().hex[:10]}"
            out_path = part_dir / f"{batch_id}.parquet"

            table = pa.Table.from_pylist(records)
            pq.write_table(table, out_path, compression="snappy")

            timestamps = [r["event_timestamp"] for r in records]
            self.repo.record_archive_batch(
                batch_id=batch_id,
                event_type=etype,
                event_date=edate,
                file_path=str(out_path),
                record_count=len(records),
                min_ts=min(timestamps) if timestamps else None,
                max_ts=max(timestamps) if timestamps else None,
            )
            written_files.append(str(out_path))

        self.repo.mark_events_archived(all_event_ids)
        return {
            "status": "ARCHIVED",
            "archived_count": len(all_event_ids),
            "batches_written": len(written_files),
            "files": written_files,
        }

    def list_archive_files(self) -> list[Path]:
        if not self.archive_root.exists():
            return []
        return sorted(self.archive_root.rglob("*.parquet"))

    def get_archive_stats(self) -> dict[str, Any]:
        batches = self.repo.list_archive_batches(limit=500)
        files = self.list_archive_files()
        total_bytes = sum(f.stat().st_size for f in files if f.exists())
        total_records = sum(int(b.get("record_count") or 0) for b in batches)
        event_types = sorted({str(b.get("event_type")) for b in batches if b.get("event_type")})
        return {
            "archive_root": str(self.archive_root),
            "total_batches": len(batches),
            "total_files": len(files),
            "total_archived_records": total_records,
            "total_size_kb": round(total_bytes / 1024.0, 2),
            "event_types": event_types,
            "recent_batches": batches[:20],
        }
