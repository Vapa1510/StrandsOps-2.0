"""AWS & Toolchain Preflight Check for StrandsOps 2.0.

Checks:
1. Local CLI tools (`python`, `node`, `docker`, `aws`, `cdk`)
2. Standard boto3 credential resolution (IAM Role / SSO / STS / env)
3. Region configuration (`us-east-1` expected)
4. Optional live Amazon Bedrock Converse check (`--check-bedrock`)
5. Optional Strands Agent `@tool` round-trip check (`--check-strands`)

Never prints secret keys and never fabricates AWS success on failure.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict

try:
    from strandops.agent import (
        DEFAULT_BEDROCK_MODEL_ID,
        DEFAULT_BEDROCK_TRIAGE_MODEL_ID,
        is_retired_model_id,
    )
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
    from strandops.agent import (  # type: ignore
        DEFAULT_BEDROCK_MODEL_ID,
        DEFAULT_BEDROCK_TRIAGE_MODEL_ID,
        is_retired_model_id,
    )


def _run_version(cmd: list[str]) -> Dict[str, Any]:
    exe = shutil.which(cmd[0])
    if not exe:
        return {"available": False, "path": None, "version": None, "error": f"{cmd[0]} not found on PATH"}
    try:
        run_cmd = ["cmd.exe", "/c", exe, *cmd[1:]] if exe.lower().endswith((".cmd", ".bat")) else [exe, *cmd[1:]]
        proc = subprocess.run(run_cmd, capture_output=True, text=True, timeout=10, check=False)
        out = (proc.stdout or proc.stderr or "").strip().splitlines()
        return {
            "available": proc.returncode == 0,
            "path": exe,
            "version": out[0] if out else "",
            "returncode": proc.returncode,
            "stderr": (proc.stderr or "").strip()[:300] if proc.returncode != 0 else "",
        }
    except Exception as exc:
        return {"available": False, "path": exe, "version": None, "error": str(exc)}


def check_local_tools() -> Dict[str, Any]:
    return {
        "python": {"available": True, "path": sys.executable, "version": sys.version.split()[0]},
        "node": _run_version(["node", "--version"]),
        "npm": _run_version(["npm", "--version"]),
        "docker": _run_version(["docker", "--version"]),
        "aws": _run_version(["aws", "--version"]),
        "cdk": _run_version(["cdk", "--version"]),
    }


def check_aws_identity(region: str) -> Dict[str, Any]:
    try:
        import boto3
        from botocore.config import Config

        session = boto3.Session(region_name=region)
        creds = session.get_credentials()
        if creds is None:
            return {
                "authenticated": False,
                "region": region,
                "error": "No AWS credentials resolved via IAM role, SSO profile, STS, or environment.",
            }

        sts = session.client("sts", config=Config(connect_timeout=5, read_timeout=5, retries={"max_attempts": 1}))
        ident = sts.get_caller_identity()
        return {
            "authenticated": True,
            "region": session.region_name or region,
            "account": ident.get("Account"),
            "arn": ident.get("Arn"),
            "user_id": ident.get("UserId"),
            "credential_method": getattr(creds, "method", "unknown"),
        }
    except Exception as exc:
        return {
            "authenticated": False,
            "region": region,
            "error": f"{type(exc).__name__}: {exc}",
        }


def check_bedrock_converse(region: str, model_id: str) -> Dict[str, Any]:
    try:
        import boto3
        from botocore.config import Config

        session = boto3.Session(region_name=region)
        client = session.client(
            "bedrock-runtime",
            config=Config(connect_timeout=10, read_timeout=30, retries={"max_attempts": 1}),
        )
        resp = client.converse(
            modelId=model_id,
            messages=[{"role": "user", "content": [{"text": "Reply with exactly: PREFLIGHT_OK"}]}],
            inferenceConfig={"maxTokens": 32, "temperature": 0.0},
        )
        blocks = resp.get("output", {}).get("message", {}).get("content", [])
        text = "".join(b.get("text", "") for b in blocks if isinstance(b, dict))
        return {
            "ok": True,
            "model_id": model_id,
            "region": region,
            "response": text.strip(),
            "stop_reason": resp.get("stopReason"),
            "usage": resp.get("usage", {}),
        }
    except Exception as exc:
        return {
            "ok": False,
            "model_id": model_id,
            "region": region,
            "error": f"{type(exc).__name__}: {exc}",
        }


def check_strands_tool_roundtrip(region: str, model_id: str) -> Dict[str, Any]:
    try:
        from strands import Agent, tool
        from strands.models.bedrock import BedrockModel

        called = {"count": 0}

        @tool
        def preflight_ping(echo: str = "ping") -> str:
            """Return a deterministic preflight pong string."""
            called["count"] += 1
            return json.dumps({"pong": echo, "status": "ok"})

        model = BedrockModel(model_id=model_id, region_name=region)
        agent = Agent(
            model=model,
            system_prompt="Call preflight_ping once with echo='strandops' and report the result concisely.",
            tools=[preflight_ping],
        )
        response = agent("Run the preflight_ping tool now.")
        return {
            "ok": called["count"] > 0,
            "tool_invocations": called["count"],
            "model_id": model_id,
            "reply": str(response)[:300],
        }
    except Exception as exc:
        return {
            "ok": False,
            "model_id": model_id,
            "error": f"{type(exc).__name__}: {exc}",
        }


def check_bedrock_models_config(model_id: str, triage_model_id: str) -> Dict[str, Any]:
    retired: list[str] = []
    if is_retired_model_id(model_id):
        retired.append(model_id)
    if is_retired_model_id(triage_model_id):
        retired.append(triage_model_id)
    ok = bool(model_id and triage_model_id and not retired)

    # Verify parity against infra/stack.py defaults so local config & ECS task config match
    stack_path = Path(__file__).resolve().parent.parent / "infra" / "stack.py"
    ecs_default_match = True
    if stack_path.exists():
        stack_src = stack_path.read_text(encoding="utf-8")
        ecs_default_match = (model_id in stack_src or DEFAULT_BEDROCK_MODEL_ID in stack_src) and (
            triage_model_id in stack_src or DEFAULT_BEDROCK_TRIAGE_MODEL_ID in stack_src
        )

    return {
        "ok": ok,
        "model_id": model_id,
        "triage_model_id": triage_model_id,
        "explicit_model_configured": bool((os.getenv("BEDROCK_MODEL_ID") or "").strip()),
        "explicit_triage_configured": bool((os.getenv("BEDROCK_TRIAGE_MODEL_ID") or "").strip()),
        "ecs_stack_defaults_match": model_id == DEFAULT_BEDROCK_MODEL_ID and triage_model_id == DEFAULT_BEDROCK_TRIAGE_MODEL_ID and ecs_default_match,
        "retired_models": retired,
        "error": (
            f"Retired Claude 3/3.5 model IDs are disallowed: {retired}. "
            f"Use active models such as '{DEFAULT_BEDROCK_MODEL_ID}' and '{DEFAULT_BEDROCK_TRIAGE_MODEL_ID}'."
            if retired
            else None
        ),
    }


def check_ecs_task_model_parity(
    region: str,
    model_id: str,
    triage_model_id: str,
    cluster: str | None = None,
    service: str | None = None,
) -> Dict[str, Any]:
    """Compare local model IDs against the deployed strandsops-agent-worker ECS task definition."""
    try:
        import boto3
        from botocore.config import Config

        resolved_cluster = cluster or os.getenv("AWS_ECS_CLUSTER", "strandops-hackathon")
        resolved_service = service or os.getenv("AWS_AGENT_ECS_SERVICE", "strandsops-agent-worker")
        ecs = boto3.Session(region_name=region).client(
            "ecs", config=Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 1})
        )
        desc = ecs.describe_services(cluster=resolved_cluster, services=[resolved_service])
        svcs = desc.get("services", [])
        if not svcs:
            return {"ok": False, "cluster": resolved_cluster, "service": resolved_service, "error": "Agent ECS service not found"}
        td_arn = svcs[0].get("taskDefinition", "")
        td = ecs.describe_task_definition(taskDefinition=td_arn).get("taskDefinition", {})
        containers = td.get("containerDefinitions", [])
        env_map = {e["name"]: e["value"] for e in (containers[0].get("environment", []) if containers else [])}
        ecs_model = env_map.get("BEDROCK_MODEL_ID", "")
        ecs_triage = env_map.get("BEDROCK_TRIAGE_MODEL_ID", "")
        return {
            "ok": ecs_model == model_id and ecs_triage == triage_model_id,
            "task_definition_arn": td_arn,
            "ecs_model_id": ecs_model,
            "ecs_triage_model_id": ecs_triage,
            "local_model_id": model_id,
            "local_triage_model_id": triage_model_id,
        }
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


def run_preflight(
    region: str | None = None,
    model_id: str | None = None,
    triage_model_id: str | None = None,
    verify_bedrock: bool = False,
    verify_strands: bool = False,
    verify_ecs_parity: bool = False,
) -> Dict[str, Any]:
    resolved_region = region or os.getenv("AWS_REGION", "us-east-1")
    resolved_model = (model_id or os.getenv("BEDROCK_MODEL_ID") or "").strip() or DEFAULT_BEDROCK_MODEL_ID
    resolved_triage_model = (
        (triage_model_id or os.getenv("BEDROCK_TRIAGE_MODEL_ID") or "").strip()
        or DEFAULT_BEDROCK_TRIAGE_MODEL_ID
    )
    model_policy = check_bedrock_models_config(resolved_model, resolved_triage_model)

    report: Dict[str, Any] = {
        "region": resolved_region,
        "model_id": resolved_model,
        "triage_model_id": resolved_triage_model,
        "model_policy": model_policy,
        "tools": check_local_tools(),
        "aws_identity": check_aws_identity(resolved_region),
    }
    if verify_bedrock:
        if not model_policy["ok"]:
            report["bedrock_converse"] = {"ok": False, "model_id": resolved_model, "error": model_policy["error"]}
            report["bedrock_triage_converse"] = {"ok": False, "model_id": resolved_triage_model, "error": model_policy["error"]}
        else:
            report["bedrock_converse"] = check_bedrock_converse(resolved_region, resolved_model)
            report["bedrock_triage_converse"] = check_bedrock_converse(resolved_region, resolved_triage_model)
    if verify_strands:
        if not model_policy["ok"]:
            report["strands_roundtrip"] = {"ok": False, "model_id": resolved_model, "error": model_policy["error"]}
        else:
            report["strands_roundtrip"] = check_strands_tool_roundtrip(resolved_region, resolved_model)
    if verify_ecs_parity:
        report["ecs_task_parity"] = check_ecs_task_model_parity(resolved_region, resolved_model, resolved_triage_model)

    identity_ok = bool(report["aws_identity"].get("authenticated"))
    policy_ok = bool(model_policy.get("ok"))
    bedrock_ok = True if not verify_bedrock else (
        bool(report.get("bedrock_converse", {}).get("ok"))
        and bool(report.get("bedrock_triage_converse", {}).get("ok"))
    )
    strands_ok = True if not verify_strands else bool(report.get("strands_roundtrip", {}).get("ok"))
    ecs_ok = True if not verify_ecs_parity else bool(report.get("ecs_task_parity", {}).get("ok"))
    report["ready_for_aws"] = identity_ok and policy_ok and bedrock_ok and strands_ok and ecs_ok
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="StrandsOps 2.0 AWS & toolchain preflight validation")
    parser.add_argument("--region", default=None, help="AWS region override (default: AWS_REGION or us-east-1)")
    parser.add_argument("--model-id", default=None, help="Bedrock primary model/inference profile ID")
    parser.add_argument("--triage-model-id", default=None, help="Bedrock triage model/inference profile ID")
    parser.add_argument("--check-bedrock", action="store_true", help="Invoke live Amazon Bedrock Converse API")
    parser.add_argument("--check-strands", action="store_true", help="Run live Strands @tool round-trip against Bedrock")
    parser.add_argument("--check-ecs", action="store_true", help="Verify deployed ECS agent task matches local model config")
    args = parser.parse_args()

    report = run_preflight(
        region=args.region,
        model_id=args.model_id,
        triage_model_id=args.triage_model_id,
        verify_bedrock=args.check_bedrock,
        verify_strands=args.check_strands,
        verify_ecs_parity=args.check_ecs,
    )
    print(json.dumps(report, indent=2, default=str))
    return 0 if report["ready_for_aws"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
