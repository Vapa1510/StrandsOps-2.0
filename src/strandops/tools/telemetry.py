"""Telemetry inspection tool for StrandsOps.

Allows the SRE agent to observe real-time metrics across microservices,
comparing against SLA benchmarks.
"""
from __future__ import annotations

import json
from strands import tool
from strandops.cloud_backend import cloud, list_known_services
from strandops.safety_policy import safety_policy
from strandops.simulator.provider import get_cloud_provider
from strandops.sla import is_sla_breached, max_error_rate_pct, max_p99_latency_ms


@tool
def inspect_telemetry(service_name: str = "") -> str:
    """Inspect real-time telemetry metrics for microservices and cloud infrastructure.

    Returns latency (P50, P95, P99), error rates, throughput (RPS), and memory
    consumption. Highlights any metrics exceeding SLA thresholds.

    Args:
        service_name: Optional name of the service to inspect (e.g. 'festive-order-worker',
                      'inventory-worker', 'payment-gateway', 'order-service', 'api-gateway').
                      Omit to inspect all services across the topology.
    """
    raw = service_name.strip().lower().replace(" ", "-").replace("_", "-") if service_name else ""
    target = None if raw in ("", "all", "none", "null") else raw
    provider = get_cloud_provider()

    if hasattr(provider, "live_telemetry_snapshot"):
        if target and not provider._is_allowlisted_service(target):
            return json.dumps({
                "status": "error",
                "source": "aws-live",
                "message": f"Service '{service_name}' not found. Available: {list_known_services()}",
            })
        snap = provider.live_telemetry_snapshot(target)
        if snap.get("data_quality") != "unavailable":
            safety_policy.record_evidence("telemetry")
        snapshots = provider.get_telemetry(target)
        telemetry_rows = []
        for s in snapshots:
            sla_violation = is_sla_breached(s.error_rate_pct, s.p99_latency_ms)
            telemetry_rows.append({
                "service": s.service_name,
                "status": s.status.value,
                "sla_breached": sla_violation,
                "p50_latency_ms": s.p50_latency_ms,
                "p95_latency_ms": s.p95_latency_ms,
                "p99_latency_ms": s.p99_latency_ms,
                "latency_avg_ms": s.latency_avg_ms,
                "latency_max_ms": s.latency_max_ms,
                "error_rate_pct": f"{s.error_rate_pct:.1f}%" if s.error_rate_pct is not None else None,
                "requests_per_sec": s.requests_per_sec,
                "memory_usage_mb": f"{s.memory_usage_mb:.1f} MB" if s.memory_usage_mb is not None else None,
                "memory_utilization_pct": (
                    f"{s.memory_utilization_pct:.1f}%" if s.memory_utilization_pct is not None else None
                ),
                "cpu_usage_pct": f"{s.cpu_usage_pct:.1f}%" if s.cpu_usage_pct is not None else None,
            })

        return json.dumps({
            "status": "unavailable" if snap.get("data_quality") == "unavailable" else "ok",
            "source": snap["source"],
            "timestamp": snap["timestamp"],
            "data_quality": snap["data_quality"],
            "reasons": snap["reasons"],
            "services_inspected": len(telemetry_rows),
            "sla_thresholds": {
                "max_error_rate_pct": max_error_rate_pct(),
                "max_p99_latency_ms": max_p99_latency_ms(),
            },
            "telemetry": telemetry_rows,
            "ecs": snap.get("ecs"),
            "sqs": snap.get("sqs"),
            "metrics": snap.get("metrics"),
            "orders": snap.get("orders"),
            "alarm": snap.get("alarm"),
        }, indent=2, default=str)

    snapshots = cloud.get_telemetry(target)

    if not snapshots:
        return json.dumps({
            "status": "error",
            "message": f"Service '{service_name}' not found. Available: {list_known_services()}"
        })

    report = []
    for s in snapshots:
        sla_violation = is_sla_breached(s.error_rate_pct, s.p99_latency_ms)
        report.append({
            "service": s.service_name,
            "status": s.status.value,
            "sla_breached": sla_violation,
            "p50_latency_ms": s.p50_latency_ms,
            "p95_latency_ms": s.p95_latency_ms,
            "p99_latency_ms": s.p99_latency_ms,
            "error_rate_pct": f"{s.error_rate_pct:.1f}%",
            "requests_per_sec": s.requests_per_sec,
            "memory_usage_mb": f"{s.memory_usage_mb:.1f} MB",
            "cpu_usage_pct": f"{s.cpu_usage_pct:.1f}%",
        })

    return json.dumps({
        "timestamp": snapshots[0].timestamp.isoformat(),
        "services_inspected": len(report),
        "sla_thresholds": {
            "max_error_rate_pct": max_error_rate_pct(),
            "max_p99_latency_ms": max_p99_latency_ms(),
        },
        "telemetry": report,
    }, indent=2)
