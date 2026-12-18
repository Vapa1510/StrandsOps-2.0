"""Blast Radius & Safety Gate tool for StrandsOps.

Evaluates the architectural impact and sandbox bounds of a proposed remediation
action before execution to prevent cascading failures across the topology.
"""
from __future__ import annotations

import json
import os
from strands import tool
from strandops.cloud_backend import cloud
from strandops.simulator.provider import get_cloud_provider


@tool
def analyze_blast_radius(proposed_action: str, target_service: str) -> str:
    """Evaluate the blast radius and safety risks of a proposed remediation action.

    Mandatory safety gate: Call this BEFORE executing any destructive or mutating
    remediation (such as scaling workers, rolling back a deployment, or restarting a service).

    Args:
        proposed_action: The action planned (e.g. 'scale_service', 'rollback_config',
                         'restart_service', 'quarantine_messages', 'drain_traffic').
        target_service: The service or resource targeted (e.g. 'festive-order-worker',
                        'payment-gateway', 'order-processing-queue', 'api-gateway', 'order-service').
    """
    target = target_service.strip().lower().replace(" ", "-").replace("_", "-")
    provider = get_cloud_provider()
    is_live = hasattr(provider, "live_telemetry_snapshot")
    topology = cloud.get_topology()

    dependents = [svc for svc, deps in topology.items() if target in deps]
    blast_limit = int(os.getenv("AUTO_REMEDIATE_BLAST_LIMIT", "2"))

    action = proposed_action.strip().lower()
    safe_to_proceed = True
    risk_level = "LOW"
    rationale = []

    if is_live:
        allowed_services = [s.lower() for s in provider._allowed_services()]
        if target not in allowed_services:
            risk_level = "HIGH"
            safe_to_proceed = False
            rationale.append(f"BLOCKED: Target '{target}' is outside allowlisted sandbox services {allowed_services}.")
        elif "scale" in action:
            max_w = provider._max_worker_count()
            max_d = provider._max_scale_delta()
            risk_level = "LOW"
            rationale.append(
                f"Scaling {target} adjusts ECS desiredCount without dropping active SQS consumers "
                f"(bounded to [1, {max_w}] workers, max delta ±{max_d})."
            )
        elif "rollback" in action:
            approved = provider._approved_task_definitions()
            if not approved:
                risk_level = "HIGH"
                safe_to_proceed = False
                rationale.append("BLOCKED: KNOWN_GOOD_TASK_DEFINITION_ARN is not configured.")
            else:
                risk_level = "LOW"
                rationale.append(
                    f"Rolling back {target} reverts ECS task definition strictly to allowlisted known-good revision."
                )
        elif "restart" in action:
            risk_level = "MEDIUM"
            rationale.append(f"Force new deployment on {target} replaces tasks gracefully via ECS rolling update.")
        elif any(k in action for k in ("quarantine", "drain", "flush", "cache", "circuit", "breaker", "reroute", "shift")):
            risk_level = "HIGH"
            safe_to_proceed = False
            rationale.append(f"UNSUPPORTED IN LIVE SANDBOX: '{proposed_action}' is disabled in live AWS mode; escalate to operator.")
        else:
            risk_level = "HIGH"
            safe_to_proceed = False
            rationale.append(f"Unknown action '{proposed_action}'. Blocked by live AWS safety policy.")
    else:
        if "quarantine" in action:
            risk_level = "LOW"
            rationale.append("Quarantining messages moves corrupted records to the DLQ without dropping valid order items.")
            rationale.append("Worker threads will immediately unblock and resume processing healthy messages.")

        elif "restart" in action:
            if len(dependents) > blast_limit:
                risk_level = "HIGH"
                safe_to_proceed = False
                rationale.append(f"⚠️ BLOCKED: {len(dependents)} dependents exceed auto-remediate limit ({blast_limit}). Requires human approval.")
            elif target == "payment-gateway":
                risk_level = "MEDIUM"
                rationale.append("Payment gateway has no downstream dependencies; restarting flushes connection leaks safely.")
                rationale.append(f"Upstream callers ({', '.join(dependents) or 'none'}) will experience brief retry attempts (~1-2s).")
            elif target == "order-service":
                risk_level = "HIGH"
                rationale.append("Order service is the central commerce engine. Restarting will temporarily interrupt checkout API.")
                rationale.append(f"Blast radius: {len(dependents)} direct dependent(s) ({', '.join(dependents) or 'none'}).")
                safe_to_proceed = True
                rationale.append(f"Auto-approved: {len(dependents)} dependent(s) within safety threshold ({blast_limit}).")
            else:
                risk_level = "LOW"
                rationale.append(f"Standard container reboot on {target}.")

        elif "rollback" in action:
            risk_level = "LOW"
            rationale.append(f"Rolling back configuration on {target} reverts bad rate limit parameters to tested stable baseline.")

        elif "drain" in action:
            risk_level = "MEDIUM"
            rationale.append(f"Draining traffic from {target} will redirect requests to other instances.")
            rationale.append(f"Upstream callers ({', '.join(dependents) or 'none'}) may see brief latency increase during failover.")

        elif "scale" in action:
            risk_level = "LOW"
            rationale.append(f"Scaling {target} adjusts instance count without interrupting active traffic.")
            rationale.append("Instance count is clamped to [1, 10] with a maximum delta of ±5 per operation.")

        elif "flush" in action or "cache" in action:
            risk_level = "LOW"
            rationale.append(f"Flushing cache on {target} purges stale keys without dropping database connections.")

        elif "circuit" in action or "breaker" in action:
            risk_level = "MEDIUM"
            rationale.append(f"Tripping circuit breaker on {target} sheds load from failing third-party dependency.")
            rationale.append("Preserves core checkout loop while downstream API recovers.")

        elif "reroute" in action or "shift" in action:
            risk_level = "HIGH"
            rationale.append(f"Rerouting traffic from AZ on {target} shifts ingress across availability zones.")
            rationale.append("Verify destination AZ has sufficient warm capacity before proceeding.")

        else:
            risk_level = "HIGH"
            safe_to_proceed = False
            rationale.append(f"Unknown action '{proposed_action}'. Cannot assess blast radius for unrecognized operations.")
            rationale.append("Manual review required before execution.")

    assessment = {
        "target": target,
        "proposed_action": proposed_action,
        "direct_dependents": dependents,
        "dependent_count": len(dependents),
        "blast_limit_threshold": blast_limit,
        "risk_level": risk_level,
        "safe_to_proceed": safe_to_proceed,
        "safety_rationale": rationale,
        "recommended_precaution": (
            "⚠️ Requires human approval — blocked by safety policy."
            if not safe_to_proceed
            else "Ensure traffic retries are enabled on upstream callers."
            if risk_level in ("MEDIUM", "HIGH")
            else "Proceed with standard execution."
        ),
    }

    return json.dumps(assessment, indent=2)
