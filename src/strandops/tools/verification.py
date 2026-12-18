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
from typing import Any, Dict, List, Optional

from strands import tool
from strandops.cloud_backend import cloud
from strandops.safety_policy import safety_policy
from strandops.simulator.provider import get_cloud_provider
from strandops.sla import is_sla_breached, max_error_rate_pct, max_p99_latency_ms


def _parse_iso_utc(raw: Any) -> Optional[datetime]:
    if not raw:
        return None
    if isinstance(raw, datetime):
        return raw if raw.tzinfo else raw.replace(tzinfo=timezone.utc)
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None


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
    run_id: str = "",
) -> str:
    raw = service_name.strip().lower().replace(" ", "-").replace("_", "-") if service_name else ""
    target = None if raw in ("", "all", "none", "null", "*") else raw
    if target and not provider._is_allowlisted_service(target):
        err_payload = {
            "source": "aws-live",
            "all_recovered": False,
            "all_systems_recovered": False,
            "stability": "ERROR",
            "stability_confidence": "0.0%",
            "verification_checkpoints": 0,
            "checkpoints_passed": 0,
            "checkpoints_failed": max(3, int(soak_checks or 3)),
            "distinct_metric_observations": 0,
            "checkpoint_details": [],
            "queue_healthy": False,
            "canary_verification": {"executed": False, "passed": False, "reason": "Target not allowlisted"},
            "orders_reconciliation": {"reconciled": False},
            "verdict": f"Cannot verify recovery - service '{service_name}' is not allowlisted.",
        }
        safety_policy.record_verification_result(err_payload)
        return json.dumps(err_payload, indent=2)

    min_required_checks = max(3, int(os.getenv("VERIFICATION_CHECKPOINTS", "3")))
    if isinstance(soak_checks, bool):
        requested_checks = min_required_checks
    else:
        try:
            requested_checks = int(soak_checks) if soak_checks is not None else min_required_checks
        except (TypeError, ValueError):
            requested_checks = min_required_checks
    num_checks = max(min_required_checks, min(max(requested_checks, min_required_checks), 5))
    sla_err = max_error_rate_pct()
    configured_interval = float(os.getenv("VERIFICATION_INTERVAL_SECONDS", "35"))
    if soak_window_seconds > 0:
        requested_delay = float(soak_window_seconds) / max(num_checks - 1, 1)
        delay = max(configured_interval, min(requested_delay, 30.0))
    else:
        delay = configured_interval

    remediation_at = safety_policy.get_last_remediation_at()
    intended_td = (
        safety_policy.get_intended_task_definition()
        or os.getenv("KNOWN_GOOD_TASK_DEFINITION_ARN", "").strip()
        or None
    )
    intended_desired = safety_policy.get_intended_desired_count()
    if remediation_at is not None and hasattr(provider, "wait_for_service_stable"):
        stabilize_timeout = float(os.getenv("ECS_STABILIZE_TIMEOUT_SECONDS", "120"))
        if configured_interval == 0.0 and "ECS_STABILIZE_TIMEOUT_SECONDS" not in os.environ:
            stabilize_timeout = 0.0
        provider.wait_for_service_stable(
            target,
            expected_task_definition=intended_td,
            expected_desired_count=intended_desired,
            timeout_seconds=stabilize_timeout,
        )

    checkpoint_results: List[Dict[str, Any]] = []
    visible_history: List[int] = []
    distinct_metric_timestamps: List[str] = []
    last_snap: Dict[str, Any] = {}
    freshness_sec = min(
        float(os.getenv("EVIDENCE_FRESHNESS_SECONDS", "300")),
        float(os.getenv("METRIC_FRESHNESS_SECONDS", "120")),
    )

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
            primary_td = deployments[0].get("task_definition") if deployments else None
            if running != desired or running < 1:
                reasons.append(f"ECS tasks not stabilized (running={running}, desired={desired})")
            if ecs_info.get("deployment_in_progress") or len(deployments) != 1 or primary_rollout != "COMPLETED":
                reasons.append(f"ECS deployment not completed (deployments={len(deployments)}, rollout_state={primary_rollout})")
            if ecs_info.get("all_running_tasks_match_active") is False:
                reasons.append("ECS still has running tasks on an outdated task definition revision")
            if intended_td:
                if ecs_info.get("active_task_definition") != intended_td or (primary_td and primary_td != intended_td):
                    reasons.append(
                        f"Active task definition {ecs_info.get('active_task_definition')} does not match "
                        f"intended revision ({intended_td})"
                    )

        metrics = snap.get("metrics") or {}
        err_pct = metrics.get("error_rate_pct")
        if err_pct is None:
            reasons.append("CloudWatch error rate metric is unavailable (null)")
        elif err_pct > sla_err:
            reasons.append(f"Error rate {err_pct}% exceeds SLA <= {sla_err}%")

        app_ts_raw = metrics.get("app_metric_timestamp") or metrics.get("metric_timestamp")
        app_ts = _parse_iso_utc(app_ts_raw)
        if app_ts is None:
            reasons.append("No CloudWatch order processing metric timestamp available")
        else:
            age_sec = (datetime.now(timezone.utc) - app_ts).total_seconds()
            if age_sec > freshness_sec:
                reasons.append(f"Order metric timestamp {app_ts.isoformat()} is stale ({int(age_sec)}s old)")
            elif remediation_at is not None and app_ts <= remediation_at:
                reasons.append(
                    f"Metric observation {app_ts.isoformat()} does not postdate remediation at {remediation_at.isoformat()}"
                )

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
        if healthy and app_ts is not None:
            ts_key = app_ts.isoformat()
            if ts_key not in distinct_metric_timestamps:
                distinct_metric_timestamps.append(ts_key)

        checkpoint_results.append({
            "checkpoint": idx + 1,
            "healthy": healthy,
            "data_quality": data_quality,
            "metric_timestamp": app_ts.isoformat() if app_ts else None,
            "ecs_running": ecs_info.get("running_count"),
            "ecs_desired": ecs_info.get("desired_count"),
            "sqs_visible": visible,
            "dlq_count": dlq_count,
            "error_rate_pct": err_pct,
            "reasons": reasons,
        })

    passed_count = sum(1 for c in checkpoint_results if c["healthy"])
    failed_count = num_checks - passed_count
    min_distinct = min(num_checks, max(2, int(os.getenv("MIN_DISTINCT_METRIC_OBSERVATIONS", "2"))))
    distinct_ok = len(distinct_metric_timestamps) >= min_distinct

    queue_draining = False
    if visible_history:
        if visible_history[-1] <= 5:
            queue_draining = True
        elif len(visible_history) >= 2 and visible_history[-1] < visible_history[0]:
            queue_draining = True

    canary_result: Dict[str, Any]
    if verify_canary is not True:
        canary_result = {
            "executed": False,
            "passed": False,
            "skipped": True,
            "reason": "Live canary verification is mandatory and cannot be skipped by caller.",
        }
    elif passed_count == num_checks and distinct_ok:
        canary_timeout = int(os.getenv("CANARY_TIMEOUT_SECONDS", "45"))
        canary_result = _run_live_canary_order(provider, timeout_seconds=canary_timeout)
    else:
        canary_result = {
            "executed": False,
            "passed": False,
            "reason": "Skipped because infrastructure soak checkpoints or distinct post-remediation observations failed.",
        }

    target_runs = ([run_id] if run_id else []) or safety_policy.get_active_run_ids()
    if hasattr(provider, "reconcile_orders"):
        orders_summary = provider.reconcile_orders(run_ids=target_runs)
    else:
        orders_summary = last_snap.get("orders") or {"reconciled": False}
    orders_reconciled = bool(isinstance(orders_summary, dict) and orders_summary.get("reconciled"))

    dlq_final = (last_snap.get("sqs") or {}).get("dlq_count")
    dlq_clear = dlq_final in (0, None)

    all_recovered = (
        passed_count == num_checks
        and distinct_ok
        and queue_draining
        and bool(canary_result.get("executed"))
        and bool(canary_result.get("passed"))
        and orders_reconciled
        and dlq_clear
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

    if all_recovered:
        verdict = (
            f"SUCCESS: ECS service stabilized on approved revision, {len(distinct_metric_timestamps)} distinct "
            f"post-remediation metric observations passed SLA <= {sla_err}%, SQS backlog drained "
            f"({visible_history[0]} -> {visible_history[-1]}), orders reconciled, and live canary order "
            f"{canary_result.get('order_id', '')} completed."
        )
    else:
        verdict = (
            f"{stability}: Recovery incomplete ({passed_count}/{num_checks} checkpoints passed, "
            f"distinct_observations={len(distinct_metric_timestamps)}/{min_distinct}, "
            f"queue_draining={queue_draining}, orders_reconciled={orders_reconciled}, "
            f"dlq_count={dlq_final}, canary_passed={canary_result.get('passed')})."
        )

    payload = {
        "source": "aws-live",
        "all_recovered": all_recovered,
        "all_systems_recovered": all_recovered,
        "stability": stability,
        "stability_confidence": f"{confidence}%",
        "verification_checkpoints": num_checks,
        "checkpoints_passed": passed_count,
        "checkpoints_failed": failed_count,
        "distinct_metric_observations": len(distinct_metric_timestamps),
        "min_distinct_observations_required": min_distinct,
        "queue_draining": queue_draining,
        "queue_healthy": queue_draining and dlq_clear,
        "dlq_unrecovered_count": dlq_final,
        "orders_reconciliation": orders_summary,
        "canary_verification": canary_result,
        "checkpoint_details": checkpoint_results,
        "verdict": verdict,
    }
    safety_policy.record_verification_result(payload)
    return json.dumps(payload, indent=2, default=str)


@tool
def verify_system_recovery(
    service_name: str = "",
    soak_checks: int = 3,
    soak_window_seconds: int = 0,
    verify_canary: bool = True,
    run_id: str = "",
) -> str:
    """Verify whether cloud infrastructure has recovered to healthy SLA baselines.

    Call this AFTER remediation.
    - Simulator mode: verifies error rate, P99, memory slope, latency jitter, and poison pills.
    - Live AWS mode: verifies distinct fresh post-remediation metrics, ECS deployment stability &
      intended revision, SQS backlog draining, run-scoped DynamoDB order reconciliation, and a
      mandatory live synthetic canary order.

    Args:
        service_name: Optional specific service to verify. Omit to verify all services.
        soak_checks: Number of verification checkpoints (3-5 in live AWS mode; 1-5 in simulator).
        soak_window_seconds: Total soak window duration in seconds (optional).
        verify_canary: Mandatory True in live AWS mode; False is rejected in live AWS mode.
        run_id: Optional festive order run_id to scope DynamoDB order reconciliation.
    """
    provider = get_cloud_provider()
    if hasattr(provider, "live_telemetry_snapshot"):
        return _verify_live_aws(
            provider=provider,
            service_name=service_name,
            soak_checks=soak_checks,
            soak_window_seconds=soak_window_seconds,
            verify_canary=verify_canary,
            run_id=run_id,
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
