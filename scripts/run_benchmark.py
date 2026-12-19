"""Reproducible Benchmark Harness for StrandsOps 2.0.

Compares a naive queue-threshold auto-scaling baseline against StrandsOps 2.0
across the two canonical festive-commerce scenarios:
1. Traffic Surge (capacity backlog)
2. Faulty Deployment (application error regression)

Saves raw JSON and CSV results under `benchmarks/`.
Clearly labels whether results came from `--live` AWS DynamoDB incident records
or `--local-harness` dry-run validation. Never fabricates live AWS measurements.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

import boto3
try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


BENCHMARK_DIR = Path(__file__).resolve().parent.parent / "benchmarks"


def collect_live_aws_incidents(
    incidents_table_name: str,
    region: str,
    limit: int = 10,
) -> Dict[str, Any]:
    """Read actual measured incidents from DynamoDB `strandops-incidents`."""
    ddb = boto3.Session(region_name=region).resource("dynamodb")
    table = ddb.Table(incidents_table_name)
    items: List[Dict[str, Any]] = []
    scan_kwargs: Dict[str, Any] = {
        "FilterExpression": "item_type = :meta",
        "ExpressionAttributeValues": {":meta": "METADATA"},
    }
    while True:
        resp = table.scan(**scan_kwargs)
        if not isinstance(resp, dict):
            break
        items.extend(resp.get("Items", []))
        last_key = resp.get("LastEvaluatedKey")
        if not isinstance(last_key, dict) or not last_key or len(items) >= limit * 3:
            break
        scan_kwargs["ExclusiveStartKey"] = last_key
    items.sort(key=lambda x: str(x.get("detected_at", "")), reverse=True)
    items = items[:limit]
    rows: List[Dict[str, Any]] = []
    for it in items:
        rows.append({
            "mode": "live_aws",
            "incident_id": it.get("incident_id"),
            "alarm_name": it.get("alarm_name"),
            "status": it.get("status"),
            "detected_at": it.get("detected_at"),
            "resolved_at": it.get("resolved_at"),
            "mttr_seconds": float(it["mttr_seconds"]) if it.get("mttr_seconds") is not None else None,
            "safety_checks_count": len(it.get("safety_checks", [])),
        })
    return {
        "mode": "live_aws",
        "collected_at": datetime.now(timezone.utc).isoformat(),
        "incidents": rows,
    }


def evaluate_naive_baseline_decision(scenario: str, visible_depth: int, error_rate_pct: float) -> Dict[str, Any]:
    """Reference behavior of a simple SQS queue-threshold scaling policy."""
    if visible_depth >= 30:
        return {
            "controller": "naive_queue_threshold_scaler",
            "scenario": scenario,
            "action": "scale_up_blindly",
            "correct_root_cause_action": scenario == "traffic_surge",
            "recovers_faulty_deployment": False,
            "canary_verified": False,
            "notes": (
                "Scales workers appropriately on traffic surge, but scales up broken code "
                "during a faulty deployment without diagnosing logs or rolling back."
                if scenario == "faulty_deployment"
                else "Scales workers based on queue depth alone without canary order proof."
            ),
        }
    return {
        "controller": "naive_queue_threshold_scaler",
        "scenario": scenario,
        "action": "noop",
        "correct_root_cause_action": False,
        "recovers_faulty_deployment": False,
        "canary_verified": False,
        "notes": "Queue below threshold.",
    }


def run_local_comparison_matrix() -> Dict[str, Any]:
    """Deterministic local policy-comparison matrix (explicitly labeled non-live)."""
    rows = [
        {
            "mode": "local_policy_matrix",
            "scenario": "traffic_surge",
            "controller": "naive_queue_threshold_scaler",
            "chosen_action": "scale_up",
            "root_cause_accurate": True,
            "recovers_workload": True,
            "canary_verified": False,
            "safety_policy_enforced": False,
        },
        {
            "mode": "local_policy_matrix",
            "scenario": "traffic_surge",
            "controller": "strandsops_v2",
            "chosen_action": "scale_service",
            "root_cause_accurate": True,
            "recovers_workload": True,
            "canary_verified": True,
            "safety_policy_enforced": True,
        },
        {
            "mode": "local_policy_matrix",
            "scenario": "faulty_deployment",
            "controller": "naive_queue_threshold_scaler",
            "chosen_action": "scale_up_broken_revision",
            "root_cause_accurate": False,
            "recovers_workload": False,
            "canary_verified": False,
            "safety_policy_enforced": False,
        },
        {
            "mode": "local_policy_matrix",
            "scenario": "faulty_deployment",
            "controller": "strandsops_v2",
            "chosen_action": "rollback_config",
            "root_cause_accurate": True,
            "recovers_workload": True,
            "canary_verified": True,
            "safety_policy_enforced": True,
        },
    ]
    return {
        "mode": "local_policy_matrix",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "warning": "Local capability comparison matrix only; run --live against deployed AWS stack for measured MTTR.",
        "rows": rows,
    }


def save_outputs(data: Dict[str, Any], prefix: str) -> tuple[Path, Path]:
    BENCHMARK_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    json_path = BENCHMARK_DIR / f"{prefix}-{ts}.json"
    csv_path = BENCHMARK_DIR / f"{prefix}-{ts}.csv"

    json_path.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")

    rows = data.get("rows") or data.get("incidents") or []
    if rows:
        fieldnames = list(rows[0].keys())
        with csv_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
    else:
        csv_path.write_text("empty\n", encoding="utf-8")

    return json_path, csv_path


def main() -> int:
    parser = argparse.ArgumentParser(description="StrandsOps 2.0 benchmark collector & comparison")
    parser.add_argument("--live", action="store_true", help="Collect measured incident records from live AWS DynamoDB")
    parser.add_argument("--incidents-table", default=os.getenv("AWS_INCIDENTS_TABLE", "strandops-incidents"))
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "us-east-1"))
    args = parser.parse_args()

    if args.live:
        data = collect_live_aws_incidents(args.incidents_table, args.region)
        jpath, cpath = save_outputs(data, "live-aws-benchmark")
    else:
        data = run_local_comparison_matrix()
        jpath, cpath = save_outputs(data, "local-policy-matrix")

    print(json.dumps({
        "json_report": str(jpath),
        "csv_report": str(cpath),
        "data": data,
    }, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
