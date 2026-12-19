"""Kafka topic initialization, broker availability probe, & metadata inspection."""

from __future__ import annotations

import socket
from typing import Any

from confluent_kafka.admin import AdminClient, NewTopic

from traceguard.config.loader import TraceGuardConfig
from traceguard.streaming.config import (
    build_admin_client_config,
    list_configured_topic_specs,
)
from traceguard.streaming.models import BrokerStatus


def is_broker_reachable(config: TraceGuardConfig) -> bool:
    """Fast non-blocking localhost TCP check avoiding pipeline hangs when Kafka is stopped."""
    k = config.streaming_config.kafka
    if not k.enabled:
        return False
    timeout_sec = max(k.broker_probe_timeout_ms / 1000.0, 0.15)
    for entry in k.bootstrap_servers.split(","):
        host, _, port_str = entry.strip().partition(":")
        port = int(port_str) if port_str else 9092
        try:
            with socket.create_connection((host, port), timeout=timeout_sec):
                return True
        except OSError:
            continue
    return False


class TopicAdminService:
    """Manages local Kafka KRaft topic initialization & read-only metadata inspection."""

    def __init__(self, config: TraceGuardConfig) -> None:
        self.config = config

    def get_broker_status(self) -> BrokerStatus:
        k = self.config.streaming_config.kafka
        if not k.enabled:
            return BrokerStatus(
                available=False,
                bootstrap_servers=k.bootstrap_servers,
                connection_state="NOT_CONFIGURED",
                message="Streaming is disabled in config/streaming.yaml.",
            )
        if not is_broker_reachable(self.config):
            return BrokerStatus(
                available=False,
                bootstrap_servers=k.bootstrap_servers,
                connection_state="OFFLINE",
                message=(
                    f"Kafka broker not reachable at {k.bootstrap_servers}. "
                    "Start optionally with `traceguard streaming broker start`."
                ),
            )

        try:
            admin = AdminClient(build_admin_client_config(self.config))
            md = admin.list_topics(timeout=max(k.request_timeout_ms / 1000.0, 1.5))
            topics_list: list[dict[str, Any]] = []
            for t_name, t_meta in sorted(md.topics.items()):
                if t_name.startswith("__"):
                    continue
                topics_list.append(
                    {
                        "topic": t_name,
                        "partitions": len(t_meta.partitions),
                        "error": str(t_meta.error) if t_meta.error else None,
                    }
                )
            groups_list: list[dict[str, Any]] = []
            try:
                cg_fut = admin.list_consumer_groups(request_timeout=2.0)
                cg_res = cg_fut.result()
                for g in cg_res.valid:
                    groups_list.append(
                        {"group_id": g.group_id, "state": str(getattr(g, "state", "UNKNOWN"))}
                    )
            except Exception:
                pass

            return BrokerStatus(
                available=True,
                bootstrap_servers=k.bootstrap_servers,
                connection_state="ONLINE",
                cluster_id=md.cluster_id,
                topics=topics_list,
                consumer_groups=groups_list,
                message=(
                    f"Connected to Kafka KRaft broker ({len(topics_list)} TraceGuard topic(s))."
                ),
            )
        except Exception as exc:
            return BrokerStatus(
                available=False,
                bootstrap_servers=k.bootstrap_servers,
                connection_state="OFFLINE",
                message=f"Kafka metadata query failed: {exc}",
            )

    def init_topics(self) -> list[dict[str, Any]]:
        """Create configured TraceGuard topics explicitly if not already present."""
        if not is_broker_reachable(self.config):
            raise ConnectionError(
                f"Cannot initialize topics: Kafka broker at "
                f"{self.config.streaming_config.kafka.bootstrap_servers} is OFFLINE."
            )
        admin = AdminClient(build_admin_client_config(self.config))
        existing_md = admin.list_topics(timeout=3.0)
        specs = list_configured_topic_specs(self.config.streaming_config.topics)

        to_create = [
            NewTopic(
                sp.name,
                num_partitions=sp.partitions,
                replication_factor=sp.replication_factor,
            )
            for sp in specs
            if sp.name not in existing_md.topics
        ]
        results: list[dict[str, Any]] = []
        if to_create:
            futures = admin.create_topics(to_create, request_timeout=5.0)
            for t_name, fut in futures.items():
                try:
                    fut.result()
                    results.append({"topic": t_name, "status": "CREATED"})
                except Exception as exc:
                    if "TOPIC_ALREADY_EXISTS" in str(exc):
                        results.append({"topic": t_name, "status": "EXISTS"})
                    else:
                        results.append({"topic": t_name, "status": f"ERROR: {exc}"})
        for sp in specs:
            if sp.name in existing_md.topics:
                results.append(
                    {
                        "topic": sp.name,
                        "status": "EXISTS",
                        "partitions": len(existing_md.topics[sp.name].partitions),
                    }
                )
        return sorted(results, key=lambda r: r["topic"])

    def list_topics(self) -> list[dict[str, Any]]:
        status = self.get_broker_status()
        if not status.available:
            return [
                {
                    "topic": sp.name,
                    "partitions": sp.partitions,
                    "partition_key": sp.partition_key_field,
                    "status": "CONFIGURED_OFFLINE",
                }
                for sp in list_configured_topic_specs(self.config.streaming_config.topics)
            ]
        configured = {
            sp.name: sp
            for sp in list_configured_topic_specs(self.config.streaming_config.topics)
        }
        out: list[dict[str, Any]] = []
        for t in status.topics:
            sp = configured.get(t["topic"])
            out.append(
                {
                    "topic": t["topic"],
                    "partitions": t["partitions"],
                    "partition_key": sp.partition_key_field if sp else "-",
                    "status": "ACTIVE_ON_BROKER",
                }
            )
        return out
