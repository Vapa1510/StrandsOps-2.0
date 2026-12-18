"""Remediation execution tool for StrandsOps.

Executes strictly bounded, typed self-healing actions on the cloud infrastructure
using the Pluggable SRE Runbook Registry, gated by the deterministic non-LLM
LiveSafetyPolicy when running against live AWS.
"""
from __future__ import annotations

import json
from strands import tool
from strandops.cloud_backend import cloud
from strandops.plugins.registry import registry
from strandops.safety_policy import safety_policy
from strandops.simulator.provider import get_cloud_provider

_ACTION_ALIASES = {
    "restart_container": "restart_service",
    "reboot_instance": "restart_service",
    "rollback_deployment": "rollback_config",
    "scale_instances": "scale_service",
    "scale_up": "scale_service",
    "scale_down": "scale_service",
    "drain_service": "drain_traffic",
    "drain_connections": "drain_traffic",
}


@tool
def execute_remediation(action_type: str, target: str, parameters_json: str = "{}") -> str:
    """Execute a self-healing remediation action on cloud infrastructure.

    Dispatches typed actions through the Pluggable SRE Runbook Registry.
    In live AWS mode, every call is deterministically validated by LiveSafetyPolicy
    outside the LLM before any boto3 mutation occurs.

    Args:
        action_type: The type of remediation:
                     - 'scale_service' (adds/removes instances, parameters: {"delta": N})
                     - 'rollback_config' (reverts ECS task definition to known-good revision)
                     - 'restart_service' (gracefully forces new ECS deployment)
                     - Simulator-only: 'quarantine_messages', 'drain_traffic', 'flush_cache',
                       'trip_circuit_breaker', 'reroute_traffic'
        target: The target service or resource (e.g. 'festive-order-worker',
                'order-processing-queue', 'payment-gateway').
        parameters_json: Optional JSON string of parameters (e.g. '{"delta": 2}').
    """
    raw_action = action_type.strip().lower()
    canonical_action = _ACTION_ALIASES.get(raw_action, raw_action)
    tgt = target.strip().lower().replace(" ", "-").replace("_", "-")

    params = {}
    if parameters_json:
        try:
            params = json.loads(parameters_json)
        except json.JSONDecodeError:
            try:
                import ast
                params = ast.literal_eval(parameters_json)
            except Exception:
                params = {}
    if not isinstance(params, dict):
        params = {}

    provider = get_cloud_provider()
    if hasattr(provider, "live_telemetry_snapshot"):
        decision = safety_policy.evaluate_live_remediation(
            cloud_provider=provider,
            action=canonical_action,
            target=tgt,
            parameters=params,
            require_evidence=True,
        )
        if not decision["allowed"]:
            return json.dumps({
                "status": decision["status"],
                "action_executed": canonical_action,
                "target": tgt,
                "safety_policy": decision,
                "result": {
                    "status": decision["status"],
                    "provider": "aws",
                    "escalate": decision.get("escalate", False),
                    "rule": decision["rule"],
                    "message": decision["reason"],
                },
            }, indent=2)

        if not safety_policy.acquire_mutation_lock():
            return json.dumps({
                "status": "blocked",
                "action_executed": canonical_action,
                "target": tgt,
                "result": {
                    "status": "blocked",
                    "provider": "aws",
                    "message": "Overlapping remediation mutation blocked by lock.",
                },
            }, indent=2)
        try:
            result = registry.execute(cloud=provider, action_name=canonical_action, target=tgt, parameters=params)
        finally:
            safety_policy.release_mutation_lock()

        return json.dumps({
            "action_executed": canonical_action,
            "target": tgt,
            "safety_policy": decision,
            "result": result,
        }, indent=2)

    result = registry.execute(cloud=cloud, action_name=canonical_action, target=tgt, parameters=params)

    if result.get("status") == "error" and "Unsupported action" in result.get("message", ""):
        return json.dumps({
            "status": "error",
            "message": f"Unsupported action '{action_type}'. Allowed: "
                       "['quarantine_messages', 'restart_service', 'rollback_config', 'scale_service', "
                       "'drain_traffic', 'flush_cache', 'trip_circuit_breaker', 'reroute_traffic']",
        })

    return json.dumps({
        "action_executed": canonical_action,
        "target": tgt,
        "result": result,
    }, indent=2)
