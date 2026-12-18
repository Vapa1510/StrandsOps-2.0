"""ECS deployment and task-revision inspection tool for StrandsOps 2.0."""
from __future__ import annotations

import json
from strands import tool
from strandops.cloud_backend import cloud
from strandops.safety_policy import safety_policy
from strandops.simulator.provider import get_cloud_provider


@tool
def inspect_deployment_history(service_name: str = "") -> str:
    """Inspect active task definition revision, rollout status, and recent task stop reasons.

    Use this during diagnosis to determine whether an incident coincides with a
    recent deployment / faulty task definition revision versus healthy traffic surge.

    Args:
        service_name: Optional ECS service name (defaults to configured worker service).
    """
    provider = get_cloud_provider()
    raw = service_name.strip().lower().replace(" ", "-").replace("_", "-") if service_name else ""
    target = None if raw in ("", "all", "none", "null") else raw

    if hasattr(provider, "get_deployment_history"):
        info = provider.get_deployment_history(target)
        if info.get("status") == "ok":
            safety_policy.record_evidence("deployment")
        return json.dumps(info, indent=2, default=str)

    # Simulator fallback: read simulated service_configs versions
    configs = getattr(cloud, "service_configs", {})
    if target and target not in configs:
        return json.dumps({
            "status": "error",
            "message": f"Service '{service_name}' not found. Available: {list(configs.keys())}",
        })

    selected = {target: configs[target]} if target else configs
    versions = {
        name: {
            "active_version": cfg.get("active_version"),
            "stable_version": cfg.get("stable_version"),
            "instance_count": getattr(cloud, "instance_counts", {}).get(name, 2),
        }
        for name, cfg in selected.items()
    }
    return json.dumps({
        "status": "ok",
        "source": "simulator",
        "services": versions,
    }, indent=2)
