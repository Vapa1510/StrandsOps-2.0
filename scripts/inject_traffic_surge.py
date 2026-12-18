"""Operator-only Scenario 1 injector: Festive Traffic Surge.

Verifies sandbox resource allowlist, requires explicit operator confirmation
(--yes or interactive CONFIRM), and submits a bounded festive order burst that
exceeds 1-worker throughput so SQS backlog triggers the CloudWatch alarm.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "workload"))
from order_generator import submit_orders  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Inject controlled festive traffic surge into sandbox SQS")
    parser.add_argument("--queue-url", default=os.getenv("AWS_SQS_QUEUE_URL", ""))
    parser.add_argument("--orders-table", default=os.getenv("AWS_ORDERS_TABLE", "strandops-orders"))
    parser.add_argument("--cluster", default=os.getenv("AWS_ECS_CLUSTER", "strandops-hackathon"))
    parser.add_argument("--service", default=os.getenv("AWS_ECS_SERVICE", "festive-order-worker"))
    parser.add_argument("--count", type=int, default=180, help="Bounded order burst count (max 500)")
    parser.add_argument("--rate", type=float, default=6.0, help="Orders/sec (exceeds ~2.2/s 1-worker rate)")
    parser.add_argument("--run-id", default=None)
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
    if not args.queue_url:
        print(json.dumps({"error": "MissingQueueUrl", "message": "Set AWS_SQS_QUEUE_URL or pass --queue-url."}))
        return 1
    if args.count < 1 or args.count > 500:
        print(json.dumps({"error": "OutOfBounds", "message": "--count must be between 1 and 500."}))
        return 1

    if not args.yes:
        reply = input(
            f"Confirm sending {args.count} synthetic festive orders at {args.rate}/s to "
            f"{args.queue_url} (type YES): "
        ).strip()
        if reply != "YES":
            print("Aborted by operator.")
            return 1

    res = submit_orders(
        queue_url=args.queue_url,
        orders_table_name=args.orders_table,
        count=args.count,
        rate_per_sec=args.rate,
        run_id=args.run_id,
    )
    print(json.dumps({"scenario": "traffic_surge", **res}, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
