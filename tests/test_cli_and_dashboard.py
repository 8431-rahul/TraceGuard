"""Tests for Typer CLI commands and Streamlit dashboard data service."""

from __future__ import annotations

from typer.testing import CliRunner

from traceguard.cli import app
from traceguard.config.loader import TraceGuardConfig
from traceguard.dashboard.data_service import get_run_quality_checks, load_dashboard_snapshot

runner = CliRunner()


def test_cli_end_to_end_and_dashboard_snapshot(isolated_workspace: TraceGuardConfig) -> None:
    root_arg = str(isolated_workspace.project_root)

    # Override thresholds in the temp config so small test dataset passes
    q_path = isolated_workspace.project_root / "config" / "quality_rules.yaml"
    q_text = q_path.read_text(encoding="utf-8")
    q_text = (
        q_text.replace("warning_min: 4500", "warning_min: 40")
        .replace("fail_min: 4000", "fail_min: 30")
        .replace("warning_min: 25000", "warning_min: 180")
        .replace("fail_min: 20000", "fail_min: 150")
        .replace("warning_min: 20", "warning_min: 1")
    )
    q_path.write_text(q_text, encoding="utf-8")

    init_res = runner.invoke(
        app,
        [
            "init-demo-data",
            "--seed",
            "42",
            "--days",
            "10",
            "--customers",
            "50",
            "--orders",
            "200",
            "--project-root",
            root_arg,
        ],
    )
    assert init_res.exit_code == 0, init_res.output

    run_res = runner.invoke(app, ["run-all", "--project-root", root_arg])
    assert run_res.exit_code == 0, run_res.output
    assert "customers_ingestion" in run_res.output
    assert "daily_revenue_mart" in run_res.output

    fault_res = runner.invoke(
        app,
        ["run-all", "--fault", "duplicate_burst", "--project-root", root_arg],
    )
    assert fault_res.exit_code == 1

    runs_res = runner.invoke(app, ["runs", "--project-root", root_arg])
    assert runs_res.exit_code == 0
    assert "orders_ingestion" in runs_res.output

    inc_res = runner.invoke(app, ["incidents", "--project-root", root_arg])
    assert inc_res.exit_code == 0
    assert "DUPLICATE_BURST" in inc_res.output

    snapshot = load_dashboard_snapshot(isolated_workspace.project_root)
    assert snapshot.overview["total_pipelines"] == 3
    assert snapshot.overview["total_executions"] == 6
    assert snapshot.overview["successful_executions"] == 4
    assert snapshot.overview["failed_executions"] == 2
    assert snapshot.gold_summary["total_transactions"] == 200
    assert not snapshot.incidents.empty

    sample_run_id = snapshot.run_history.iloc[0]["run_id"]
    run_checks = get_run_quality_checks(sample_run_id, isolated_workspace.project_root)
    assert isinstance(run_checks.shape[0], int)
