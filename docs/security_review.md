# TraceGuard — Security Review Summary

See the complete Phase 8C security audit and verified control matrix in [phase8_security_review.md](phase8_security_review.md).

## Key Verified Controls
- **Localhost Isolation**: Ollama restricted strictly to `127.0.0.1` / `localhost` / `::1` (`trust_env = False`); Kafka bound strictly to `127.0.0.1:9092`; Spark driver bound to `127.0.0.1` with UI disabled.
- **Zero Hardcoded Secrets**: Secret scan across `175` repository files returned `0` credential matches; `.env`, `data/`, `logs/`, `models/`, and `.cache/` are excluded in `.gitignore`.
- **SQL & Path Hardening**: Parameterized `?` queries across SQLite repositories, `_SAFE_SQLITE_IDENT_RE` validation in migrations, `validate_spark_identifier()` across Iceberg/Spark SQL queries, and canonical `validate_safe_subpath()` containment guards.
- **PII Redaction & AI Safety**: `RedactingLogFilter` on structured JSON logs + prompt-injection delimiter neutralization in `ai/redaction.py`; raw business CSV/Parquet rows never enter the RAG index; AI remains strictly read-only.
- **Human-Approved Allowlisted Recovery**: Deterministic `RecoveryAction` enum allowlist, SHA-256 immutable plan hash verification, single-use expiry enforcement, isolated staging, and atomic swap promotion.
