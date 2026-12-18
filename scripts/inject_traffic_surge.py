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


DEFAULT_ALARM_PERIOD_SECONDS = 60
DEFAULT_ALARM_EVALUATION_PERIODS = 2
DEFAULT_ALARM_THRESHOLD = 30
DEFAULT_SINGLE_WORKER_RPS = 2.2  # ~450ms per order


def estimate_backlog_above_threshold_seconds(
    count: int,
    rate_per_sec: float,
    worker_rate_per_sec: float = DEFAULT_SINGLE_WORKER_RPS,
    threshold: int = DEFAULT_ALARM_THRESHOLD,
) -> float:
    """Estimate how many seconds SQS visible backlog stays >= threshold for a uniform burst."""
    if rate_per_sec <= worker_rate_per_sec or count <= threshold:
        return 0.0
    net_rate = rate_per_sec - worker_rate_per_sec
    inject_duration = float(count) / rate_per_sec
    peak_backlog = net_rate * inject_duration
    if peak_backlog < threshold:
        return 0.0
    time_to_reach = float(threshold) / net_rate
    drain_above_threshold = (peak_backlog - float(threshold)) / worker_rate_per_sec
    return round(max(0.0, (inject_duration - time_to_reach) + drain_above_threshold), 2)


def main() -> int:
    parser = argparse.ArgumentParser(description="Inject controlled festive traffic surge into sandbox SQS")
    parser.add_argument("--queue-url", default=os.getenv("AWS_SQS_QUEUE_URL", ""))
    parser.add_argument("--orders-table", default=os.getenv("AWS_ORDERS_TABLE", "strandops-orders"))
    parser.add_argument("--cluster", default=os.getenv("AWS_ECS_CLUSTER", "strandops-hackathon"))
    parser.add_argument("--service", default=os.getenv("AWS_ECS_SERVICE", "festive-order-worker"))
    parser.add_argument("--count", type=int, default=420, help="Calibrated order burst count (max 500)")
    parser.add_argument("--rate", type=float, default=4.0, help="Orders/sec (calibrated for 2x60s CloudWatch alarm)")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--allow-short", action="store_true", help="Allow surge shorter than 2-period CloudWatch alarm window")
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

    required_duration = DEFAULT_ALARM_PERIOD_SECONDS * DEFAULT_ALARM_EVALUATION_PERIODS
    est_above_threshold = estimate_backlog_above_threshold_seconds(args.count, args.rate)
    if not args.allow_short and est_above_threshold < required_duration:
        print(json.dumps({
            "error": "SurgeTooShortForTwoPeriodAlarm",
            "estimated_backlog_above_threshold_seconds": est_above_threshold,
            "required_seconds": required_duration,
            "message": (
                f"Configured burst (count={args.count}, rate={args.rate}/s) keeps backlog >= {DEFAULT_ALARM_THRESHOLD} "
                f"for ~{est_above_threshold}s, which is shorter than the {required_duration}s 2-period CloudWatch alarm."
            ),
        }))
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
