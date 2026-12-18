"""Recovery verification for StrandsOps.

An incident is not closed until live telemetry stays stable across a soak window.
In simulator mode: checks per-checkpoint SLA, memory slope (+15%), latency jitter (+20%),
and poison pills.
In live AWS mode: verifies fresh metrics, ECS rollout stability, known-good task
definition, SQS backlog draining, DynamoDB order reconciliation, and a live
synthetic canary order end-to-end.
"""
from __future__ import annotations

import json
import os
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List

from strands import tool
from strandops.cloud_backend import cloud
from strandops.simulator.provider import get_cloud_provider
from strandops.sla import is_sla_breached, max_error_rate_pct, max_p99_latency_ms


def _run_live_canary_order(provider: Any, timeout_seconds: int = 45) -> Dict[str, Any]:
    """Submit a single synthetic canary order through SQS -> ECS worker -> DynamoDB and wait for COMPLETED."""
    if not getattr(provider, "sqs_queue_url", "") or not getattr(provider, "orders_table_name", ""):
        return {
            "executed": False,
            "passed": False,
            "reason": "AWS_SQS_QUEUE_URL or AWS_ORDERS_TABLE is not configured for canary verification.",
        }

    now = datetime.now(timezone.utc).isoformat()
    order_id = f"CANARY-{uuid.uuid4().hex[:8].upper()}"
    order_payload = {
        "order_id": order_id,
        "run_id": "canary-verification",
        "product": "Diwali Royal Mithai Hamper",
        "quantity": 1,
        "amount_inr": 1499,
        "currency": "INR",
        "status": "PENDING",
        "is_canary": True,
        "created_at": now,
    }

    try:
        table = provider.ddb.Table(provider.orders_table_name)
        table.put_item(
            Item={
                **order_payload,
                "amount_inr": Decimal(str(order_payload["amount_inr"])),
                "updated_at": now,
            }
        )
        provider.sqs.send_message(
            QueueUrl=provider.sqs_queue_url,
            MessageBody=json.dumps(order_payload),
        )
    except Exception as exc:
        return {
            "executed": True,
            "passed": False,
            "order_id": order_id,
            "reason": f"Failed to submit canary order: {type(exc).__name__}: {exc}",
        }

    deadline = time.monotonic() + timeout_seconds
    poll_interval = float(os.getenv("CANARY_POLL_INTERVAL_SECONDS", "2.0"))
    last_status = "PENDING"
    while time.monotonic() <= deadline:
        try:
            resp = table.get_item(Key={"order_id": order_id})
            item = resp.get("Item") or {}
            last_status = item.get("status", "UNKNOWN")
            if last_status == "COMPLETED":
                rev = item.get("worker_revision", "")
                if "faulty" in str(rev).lower():
                    return {
                        "executed": True,
                        "passed": False,
                        "order_id": order_id,
                        "status": last_status,
                        "worker_revision": rev,
                        "reason": f"Canary order processed by faulty worker revision '{rev}'.",
                    }
                return {
                    "executed": True,
                    "passed": True,
                    "order_id": order_id,
                    "status": "COMPLETED",
                    "worker_revision": rev,
                    "processed_at": item.get("processed_at"),
                }
            if last_status == "FAILED":
                return {
                    "executed": True,
                    "passed": False,
                    "order_id": order_id,
                    "status": "FAILED",
                    "error_type": item.get("last_error_type"),
                    "reason": item.get("last_error_message") or "Canary order failed processing.",
                }
        except Exception as exc:
            last_status = f"POLL_ERROR:{type(exc).__name__}"
        time.sleep(poll_interval)

    return {
        "executed": True,
        "passed": False,
        "order_id": order_id,
        "status": last_status,
        "reason": f"Canary order {order_id} did not reach COMPLETED within {timeout_seconds}s.",
    }


def _verify_live_aws(
    provider: Any,
    service_name: str,
    soak_checks: int,
    soak_window_seconds: int,
    verify_canary: bool,
) -> str:
    raw = service_name.strip().lower().replace(" ", "-").replace("_", "-") if service_name else ""
    target = None if raw in ("", "all", "none", "null", "*") else raw
    if target and not provider._is_allowlisted_service(target):
        return json.dumps({
            "all_recovered": False,
            "all_systems_recovered": False,
            "stability": "ERROR",
            "stability_confidence": "0.0%",
            "verification_checkpoints": 0,
            "checkpoints_passed": 0,
            "checkpoints_failed": soak_checks,
            "checkpoint_details": [],
            "queue_healthy": False,
            "verdict": f"Cannot verify recovery - service '{service_name}' is not allowlisted.",
        }, indent=2)

    default_checks = int(os.getenv("VERIFICATION_CHECKPOINTS", "3"))
    num_checks = max(1, min(int(soak_checks or default_checks), 5))
    sla_err = max_error_rate_pct()
    if soak_window_seconds > 0:
        delay = min(float(soak_window_seconds) / max(num_checks - 1, 1), 30.0)
    else:
        delay = float(os.getenv("VERIFICATION_INTERVAL_SECONDS", "15"))

    checkpoint_results: List[Dict[str, Any]] = []
    visible_history: List[int] = []
    last_snap: Dict[str, Any] = {}

    for idx in range(num_checks):
        if idx > 0 and delay > 0:
            time.sleep(delay)

        snap = provider.live_telemetry_snapshot(target)
        last_snap = snap
        reasons: List[str] = []

        data_quality = snap.get("data_quality", "unavailable")
        if data_quality != "fresh":
            reasons.append(f"Telemetry data_quality='{data_quality}' (must be 'fresh'): {'; '.join(snap.get('reasons', []))}")

        ecs_info = snap.get("ecs") or {}
        if ecs_info.get("status") != "ok":
            reasons.append(ecs_info.get("error") or "ECS service status unavailable")
        else:
            desired = int(ecs_info.get("desired_count") or 0)
            running = int(ecs_info.get("running_count") or 0)
            deployments = ecs_info.get("deployments") or []
            primary_rollout = deployments[0].get("rollout_state") if deployments else None
            if running != desired or running < 1:
                reasons.append(f"ECS tasks not stabilized (running={running}, desired={desired})")
            if ecs_info.get("deployment_in_progress") or len(deployments) != 1 or primary_rollout != "COMPLETED":
                reasons.append(f"ECS deployment not completed (deployments={len(deployments)}, rollout_state={primary_rollout})")
            known_good = os.getenv("KNOWN_GOOD_TASK_DEFINITION_ARN", "").strip()
            if known_good and ecs_info.get("active_task_definition") != known_good:
                reasons.append(
                    f"Active task definition {ecs_info.get('active_task_definition')} does not match "
                    f"KNOWN_GOOD_TASK_DEFINITION_ARN ({known_good})"
                )

        metrics = snap.get("metrics") or {}
        err_pct = metrics.get("error_rate_pct")
        if err_pct is None:
            reasons.append("CloudWatch error rate metric is unavailable (null)")
        elif err_pct > sla_err:
            reasons.append(f"Error rate {err_pct}% exceeds SLA <= {sla_err}%")

        sqs_info = snap.get("sqs") or {}
        visible = sqs_info.get("approximate_messages_visible")
        dlq_count = sqs_info.get("dlq_count")
        if visible is None:
            reasons.append("SQS queue depth is unavailable")
        else:
            visible_history.append(int(visible))
            if len(visible_history) >= 2 and visible > visible_history[-2] and visible > 5:
                reasons.append(f"SQS backlog grew ({visible_history[-2]} -> {visible}) instead of draining")

        healthy = len(reasons) == 0
        checkpoint_results.append({
            "checkpoint": idx + 1,
            "healthy": healthy,
            "data_quality": data_quality,
            "ecs_running": ecs_info.get("running_count"),
            "ecs_desired": ecs_info.get("desired_count"),
            "sqs_visible": visible,
            "dlq_count": dlq_count,
            "error_rate_pct": err_pct,
            "reasons": reasons,
        })

    passed_count = sum(1 for c in checkpoint_results if c["healthy"])
    failed_count = num_checks - passed_count

    queue_draining = False
    if visible_history:
        if visible_history[-1] <= 5:
            queue_draining = True
        elif len(visible_history) >= 2 and visible_history[-1] < visible_history[0]:
            queue_draining = True

    canary_result: Dict[str, Any]
    if verify_canary and passed_count == num_checks:
        canary_timeout = int(os.getenv("CANARY_TIMEOUT_SECONDS", "45"))
        canary_result = _run_live_canary_order(provider, timeout_seconds=canary_timeout)
    elif not verify_canary:
        canary_result = {"executed": False, "passed": True, "reason": "Canary skipped by caller"}
    else:
        canary_result = {"executed": False, "passed": False, "reason": "Skipped because infrastructure soak checkpoints failed"}

    all_recovered = (
        passed_count == num_checks
        and queue_draining
        and bool(canary_result.get("passed"))
    )

    if last_snap.get("data_quality") == "unavailable" and passed_count == 0:
        stability = "UNAVAILABLE"
    elif all_recovered:
        stability = "STABLE"
    elif passed_count > 0:
        stability = "UNSTABLE_FLAPPING"
    else:
        stability = "DEGRADED"

    confidence = round((passed_count / num_checks) * 100.0, 1)
    if not all_recovered and confidence > 50.0:
        confidence = 50.0

    orders_summary = last_snap.get("orders")
    dlq_final = (last_snap.get("sqs") or {}).get("dlq_count")
    if all_recovered:
        verdict = (
            f"SUCCESS: ECS service stabilized on approved revision, SQS backlog drained "
            f"({visible_history[0]} -> {visible_history[-1]}), error rate <= {sla_err}%, "
            f"and live canary order {canary_result.get('order_id', '')} completed."
        )
    else:
        verdict = (
            f"{stability}: Recovery incomplete ({passed_count}/{num_checks} checkpoints passed, "
            f"queue_draining={queue_draining}, canary_passed={canary_result.get('passed')})."
        )

    return json.dumps({
        "source": "aws-live",
        "all_recovered": all_recovered,
        "all_systems_recovered": all_recovered,
        "stability": stability,
        "stability_confidence": f"{confidence}%",
        "verification_checkpoints": num_checks,
        "checkpoints_passed": passed_count,
        "checkpoints_failed": failed_count,
        "queue_draining": queue_draining,
        "queue_healthy": queue_draining and (dlq_final in (0, None)),
        "dlq_unrecovered_count": dlq_final,
        "orders_reconciliation": orders_summary,
        "canary_verification": canary_result,
        "checkpoint_details": checkpoint_results,
        "verdict": verdict,
    }, indent=2, default=str)


@tool
def verify_system_recovery(
    service_name: str = "",
    soak_checks: int = 1,
    soak_window_seconds: int = 0,
    verify_canary: bool = True,
) -> str:
    """Verify whether cloud infrastructure has recovered to healthy SLA baselines.

    Call this AFTER remediation.
    - Simulator mode: verifies error rate, P99, memory slope, latency jitter, and poison pills.
    - Live AWS mode: verifies fresh telemetry, ECS deployment stability & active revision,
      SQS backlog draining, DynamoDB order reconciliation, and a live synthetic canary order.

    Args:
        service_name: Optional specific service to verify. Omit to verify all services.
        soak_checks: Number of verification checkpoints (1-5). Use soak_checks=3 for incidents.
        soak_window_seconds: Total soak window duration in seconds (optional).
        verify_canary: In live AWS mode, submit and verify a synthetic canary order (default True).
    """
    provider = get_cloud_provider()
    if hasattr(provider, "live_telemetry_snapshot"):
        return _verify_live_aws(
            provider=provider,
            service_name=service_name,
            soak_checks=soak_checks,
            soak_window_seconds=soak_window_seconds,
            verify_canary=verify_canary,
        )

    raw = service_name.strip().lower().replace(" ", "-").replace("_", "-") if service_name else ""
    target = None if raw in ("", "all", "none", "null", "*") else raw

    num_checks = max(1, min(int(soak_checks), 5))
    sla_err = max_error_rate_pct()
    sla_p99 = max_p99_latency_ms()

    initial_check = cloud.get_telemetry(target)
    if target and not initial_check:
        return json.dumps({
            "all_recovered": False,
            "all_systems_recovered": False,
            "stability": "ERROR",
            "stability_confidence": "0.0%",
            "verification_checkpoints": 0,
            "checkpoints_passed": 0,
            "checkpoints_failed": num_checks,
            "checkpoint_details": [],
            "queue_healthy": False,
            "healthy_services": [],
            "unrecovered_services": [{"service": service_name, "error": f"Unknown service '{service_name}'"}],
            "verdict": (
                f"Cannot verify recovery - service '{service_name}' "
                "does not exist in the cluster topology."
            ),
        }, indent=2)

    checkpoint_results = []
    telemetry_history = []
    all_checkpoints_healthy = True

    all_failing_services = []
    failing_services = []
    healthy_services = []
    queue = cloud.get_queue_state()
    queue_healthy = len(queue.poison_pill_ids) == 0

    delay = 0.5
    if soak_window_seconds > 0:
        delay = min(float(soak_window_seconds) / max(num_checks - 1, 1), 1.0)

    for checkpoint_idx in range(num_checks):
        if checkpoint_idx > 0:
            time.sleep(delay)

        snapshots = cloud.get_telemetry(target)
        if not snapshots:
            all_checkpoints_healthy = False
            checkpoint_results.append({
                "checkpoint": checkpoint_idx + 1,
                "healthy": False,
                "failing_count": -1,
                "error": "no telemetry returned",
            })
            continue

        telemetry_history.append(snapshots)
        failing_services = []
        healthy_services = []

        for s in snapshots:
            is_failing = is_sla_breached(s.error_rate_pct, s.p99_latency_ms)
            entry = {
                "service": s.service_name,
                "error_rate_pct": f"{s.error_rate_pct:.1f}%",
                "p99_latency_ms": f"{s.p99_latency_ms:.1f} ms",
                "memory_mb": s.memory_usage_mb,
                "status": s.status.value,
            }
            if is_failing:
                failing_services.append(entry)
                if not any(f["service"] == entry["service"] for f in all_failing_services):
                    all_failing_services.append(entry)
            else:
                healthy_services.append(entry)

        queue = cloud.get_queue_state()
        queue_healthy = len(queue.poison_pill_ids) == 0

        checkpoint_healthy = (len(failing_services) == 0) and queue_healthy
        if not checkpoint_healthy:
            all_checkpoints_healthy = False

        checkpoint_results.append({
            "checkpoint": checkpoint_idx + 1,
            "healthy": checkpoint_healthy,
            "failing_count": len(failing_services),
        })

    passed_count = sum(1 for c in checkpoint_results if c["healthy"])
    failed_count = num_checks - passed_count

    memory_leaking_again = False
    if len(telemetry_history) >= 2:
        first_pass = {s.service_name: s.memory_usage_mb for s in telemetry_history[0]}
        last_pass = {s.service_name: s.memory_usage_mb for s in telemetry_history[-1]}
        for svc_name, init_mem in first_pass.items():
            final_mem = last_pass.get(svc_name, init_mem)
            if final_mem > init_mem * 1.15:
                memory_leaking_again = True
                break

    latency_jitter_unstable = False
    if len(telemetry_history) >= 2:
        first_lat = {s.service_name: s.p99_latency_ms for s in telemetry_history[0]}
        last_lat = {s.service_name: s.p99_latency_ms for s in telemetry_history[-1]}
        for svc_name, init_p99 in first_lat.items():
            final_p99 = last_lat.get(svc_name, init_p99)
            if init_p99 > 0 and (final_p99 - init_p99) / init_p99 > 0.20:
                latency_jitter_unstable = True
                break

    is_flapping = (passed_count > 0 and failed_count > 0) or memory_leaking_again or latency_jitter_unstable

    if is_flapping:
        stability = "UNSTABLE_FLAPPING"
        verdict = (
            f"UNSTABLE: Passed {passed_count}/{num_checks} checkpoints but failed "
            f"{failed_count} or showed rising memory / latency jitter. Soak check failed."
        )
        all_checkpoints_healthy = False
        stability_confidence = round(min((passed_count / num_checks) * 100, 50.0), 1)
    elif all_checkpoints_healthy:
        stability = "STABLE"
        verdict = (
            f"SUCCESS: Services within SLA (err ≤ {sla_err}%, P99 ≤ {sla_p99} ms) "
            "across the soak window."
        )
        stability_confidence = round((passed_count / num_checks) * 100, 1)
    else:
        stability = "DEGRADED"
        verdict = (
            f"DEGRADED: One or more services still breach SLA "
            f"(err ≤ {sla_err}% / P99 ≤ {sla_p99} ms) across checkpoints."
        )
        stability_confidence = round((passed_count / num_checks) * 100, 1)

    return json.dumps({
        "all_recovered": all_checkpoints_healthy,
        "all_systems_recovered": all_checkpoints_healthy,
        "stability": stability,
        "stability_confidence": f"{stability_confidence}%",
        "verification_checkpoints": num_checks,
        "checkpoints_passed": passed_count,
        "checkpoints_failed": failed_count,
        "memory_slope_stable": not memory_leaking_again,
        "latency_jitter_stable": not latency_jitter_unstable,
        "checkpoint_details": checkpoint_results,
        "queue_healthy": queue_healthy,
        "healthy_services": healthy_services,
        "unrecovered_services": all_failing_services if is_flapping else failing_services,
        "verdict": verdict,
    }, indent=2)
