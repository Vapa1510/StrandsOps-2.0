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
from typing import Any, Dict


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


def run_preflight(
    region: str | None = None,
    model_id: str | None = None,
    verify_bedrock: bool = False,
    verify_strands: bool = False,
) -> Dict[str, Any]:
    resolved_region = region or os.getenv("AWS_REGION", "us-east-1")
    resolved_model = model_id or os.getenv("BEDROCK_MODEL_ID", "us.anthropic.claude-3-5-sonnet-20241022-v2:0")

    report: Dict[str, Any] = {
        "region": resolved_region,
        "model_id": resolved_model,
        "tools": check_local_tools(),
        "aws_identity": check_aws_identity(resolved_region),
    }
    if verify_bedrock:
        report["bedrock_converse"] = check_bedrock_converse(resolved_region, resolved_model)
    if verify_strands:
        report["strands_roundtrip"] = check_strands_tool_roundtrip(resolved_region, resolved_model)

    identity_ok = bool(report["aws_identity"].get("authenticated"))
    bedrock_ok = True if not verify_bedrock else bool(report.get("bedrock_converse", {}).get("ok"))
    strands_ok = True if not verify_strands else bool(report.get("strands_roundtrip", {}).get("ok"))
    report["ready_for_aws"] = identity_ok and bedrock_ok and strands_ok
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="StrandsOps 2.0 AWS & toolchain preflight validation")
    parser.add_argument("--region", default=None, help="AWS region override (default: AWS_REGION or us-east-1)")
    parser.add_argument("--model-id", default=None, help="Bedrock model/inference profile ID")
    parser.add_argument("--check-bedrock", action="store_true", help="Invoke live Amazon Bedrock Converse API")
    parser.add_argument("--check-strands", action="store_true", help="Run live Strands @tool round-trip against Bedrock")
    args = parser.parse_args()

    report = run_preflight(
        region=args.region,
        model_id=args.model_id,
        verify_bedrock=args.check_bedrock,
        verify_strands=args.check_strands,
    )
    print(json.dumps(report, indent=2, default=str))
    return 0 if report["ready_for_aws"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
