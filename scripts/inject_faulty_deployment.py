"""Operator-only Scenario 2 injector: Faulty Deployment Rollout.

Verifies sandbox resource allowlist, requires explicit operator confirmation,
updates `festive-order-worker` to the registered `FAULTY_TASK_DEFINITION_ARN`
(`WORKER_FAULT_MODE=faulty`), and sends normal order traffic so real
application errors and backlog accumulate without crashing the container.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "workload"))
from order_generator import submit_orders  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Inject controlled faulty worker deployment into sandbox ECS")
    parser.add_argument("--cluster", default=os.getenv("AWS_ECS_CLUSTER", "strandops-hackathon"))
    parser.add_argument("--service", default=os.getenv("AWS_ECS_SERVICE", "festive-order-worker"))
    parser.add_argument("--faulty-task-def", default=os.getenv("FAULTY_TASK_DEFINITION_ARN", ""))
    parser.add_argument("--queue-url", default=os.getenv("AWS_SQS_QUEUE_URL", ""))
    parser.add_argument("--orders-table", default=os.getenv("AWS_ORDERS_TABLE", "strandops-orders"))
    parser.add_argument("--count", type=int, default=80, help="Steady order count (max 300)")
    parser.add_argument("--rate", type=float, default=2.0, help="Orders/sec")
    parser.add_argument("--yes", action="store_true", help="Skip interactive confirmation prompt")
    args = parser.parse_args()

    allowed_cluster = os.getenv("STRANDSOPS_ALLOWED_CLUSTER", "strandops-hackathon")
    allowed_service = os.getenv("STRANDSOPS_ALLOWED_SERVICE", "festive-order-worker")
    if args.cluster != allowed_cluster or args.service != allowed_service:
        print(json.dumps({
            "error": "SandboxTargetMismatch",
            "message": f"Refusing target {args.cluster}/{args.service}; expected {allowed_cluster}/{allowed_service}.",
        }))
        return 1
    if not args.faulty_task_def or not args.queue_url:
        print(json.dumps({
            "error": "MissingConfig",
            "message": "Provide --faulty-task-def (FAULTY_TASK_DEFINITION_ARN) and --queue-url (AWS_SQS_QUEUE_URL).",
        }))
        return 1
    if args.count < 1 or args.count > 300:
        print(json.dumps({"error": "OutOfBounds", "message": "--count must be between 1 and 300."}))
        return 1

    if not args.yes:
        reply = input(
            f"Confirm deploying faulty task definition {args.faulty_task_def} to {args.cluster}/{args.service} "
            f"and sending {args.count} orders (type YES): "
        ).strip()
        if reply != "YES":
            print("Aborted by operator.")
            return 1

    region = os.getenv("AWS_REGION", "us-east-1")
    ecs = boto3.Session(region_name=region).client("ecs")
    upd = ecs.update_service(
        cluster=args.cluster,
        service=args.service,
        taskDefinition=args.faulty_task_def,
        desiredCount=1,
    )
    req_id = upd.get("ResponseMetadata", {}).get("RequestId")
    print(json.dumps({
        "step": "faulty_deployment_requested",
        "task_definition": args.faulty_task_def,
        "aws_request_id": req_id,
    }))

    # Brief pause to let ECS schedule the faulty revision before sending traffic
    time.sleep(15)
    traffic = submit_orders(
        queue_url=args.queue_url,
        orders_table_name=args.orders_table,
        count=args.count,
        rate_per_sec=args.rate,
    )
    print(json.dumps({"scenario": "faulty_deployment", "traffic": traffic}, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
