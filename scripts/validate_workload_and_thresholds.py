"""Live AWS sustained workload, repeated-failure, and threshold validation harness.

Validates (without needing Bedrock):
1. Sustained healthy traffic (> baseline 10 orders) through SQS -> ECS -> DynamoDB -> CloudWatch.
2. Empirical worker throughput vs configured scaling limits (MAX_WORKER_COUNT=4) and verification cadence.
3. Controlled repeated malformed-message failures (< error alarm threshold) verifying retry/CloudWatch logging.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import boto3
from dotenv import load_dotenv

load_dotenv()

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "workload"))
from order_generator import submit_orders  # noqa: E402


def _percentile(sorted_vals: List[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return round(sorted_vals[idx], 2)


def run_sustained_load(
    queue_url: str,
    orders_table_name: str,
    region: str,
    count: int = 65,
    rate: float = 2.0,
) -> Dict[str, Any]:
    run_id = f"sustained-{uuid.uuid4().hex[:8]}"
    t0 = time.perf_counter()
    submit = submit_orders(
        queue_url=queue_url,
        orders_table_name=orders_table_name,
        count=count,
        rate_per_sec=rate,
        run_id=run_id,
        region_name=region,
    )

    ddb = boto3.Session(region_name=region).resource("dynamodb")
    sqs = boto3.Session(region_name=region).client("sqs")
    table = ddb.Table(orders_table_name)

    deadline = time.monotonic() + 180.0
    items: List[Dict[str, Any]] = []
    while time.monotonic() <= deadline:
        resp = table.query(
            IndexName="run_id-index",
            KeyConditionExpression=boto3.dynamodb.conditions.Key("run_id").eq(run_id),
        )
        items = resp.get("Items", [])
        completed = [it for it in items if it.get("status") == "COMPLETED"]
        if len(completed) == count:
            break
        time.sleep(2.0)

    total_elapsed = round(time.perf_counter() - t0, 2)
    completed = [it for it in items if it.get("status") == "COMPLETED"]
    latencies = sorted(
        float(it["processing_latency_ms"])
        for it in completed
        if it.get("processing_latency_ms") is not None
    )
    unique_ids = {it["order_id"] for it in completed}
    attrs = sqs.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    ).get("Attributes", {})

    measured_throughput = round(len(completed) / max(total_elapsed, 0.1), 2)
    max_workers = int(os.getenv("MAX_WORKER_COUNT", "4"))
    ver_interval = float(os.getenv("VERIFICATION_INTERVAL_SECONDS", "35"))
    ver_checks = int(os.getenv("VERIFICATION_CHECKPOINTS", "3"))
    total_ver_window = round(ver_interval * max(ver_checks - 1, 1), 1)
    est_scaled_capacity_rps = round(measured_throughput * max_workers, 2)

    return {
        "run_id": run_id,
        "submitted": submit["submitted_count"],
        "completed_unique": len(unique_ids),
        "elapsed_seconds": total_elapsed,
        "measured_single_worker_rps": measured_throughput,
        "latency_ms": {
            "p50": _percentile(latencies, 50),
            "p95": _percentile(latencies, 95),
            "p99": _percentile(latencies, 99),
            "mean": round(statistics.mean(latencies), 2) if latencies else 0.0,
        },
        "sqs_post_drain": {
            "visible": int(attrs.get("ApproximateNumberOfMessages", 0)),
            "not_visible": int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0)),
        },
        "threshold_validation": {
            "max_worker_count": max_workers,
            "projected_max_cluster_rps": est_scaled_capacity_rps,
            "surge_rate_rps": 4.0,
            "surge_headroom_ratio": round(est_scaled_capacity_rps / 4.0, 2),
            "verification_checkpoints": ver_checks,
            "verification_interval_seconds": ver_interval,
            "total_verification_span_seconds": total_ver_window,
            "cloudwatch_period_seconds": 60,
            "spans_distinct_cloudwatch_periods": total_ver_window >= 60.0,
        },
    }


def run_controlled_repeated_failures(
    queue_url: str,
    log_group: str,
    region: str,
    failure_count: int = 3,
    wait_seconds: int = 75,
) -> Dict[str, Any]:
    """Send < threshold malformed payloads to verify retry delivery & CloudWatch logging without triggering alarm."""
    session = boto3.Session(region_name=region)
    sqs = session.client("sqs")
    logs = session.client("logs")
    cw = session.client("cloudwatch")

    marker = f"repeat-fail-{uuid.uuid4().hex[:8]}"
    started_ms = int((datetime.now(timezone.utc) - timedelta(seconds=5)).timestamp() * 1000)

    sent_ids: List[str] = []
    for idx in range(failure_count):
        # Missing 'order_id' causes OrderWorker._parse_order() -> ValueError without touching DynamoDB
        resp = sqs.send_message(
            QueueUrl=queue_url,
            MessageBody=json.dumps({"malformed_marker": marker, "seq": idx + 1}),
        )
        sent_ids.append(resp["MessageId"])

    time.sleep(wait_seconds)

    events = logs.filter_log_events(
        logGroupName=log_group,
        startTime=started_ms,
        filterPattern="ValueError",
        limit=100,
    ).get("events", [])
    matched_by_msg: Dict[str, int] = {mid: 0 for mid in sent_ids}
    for ev in events:
        msg_str = ev.get("message", "")
        for mid in sent_ids:
            if mid in msg_str:
                matched_by_msg[mid] += 1

    # Reclaim/delete any remaining test messages from queue or DLQ to leave sandbox clean
    dlq_url = os.getenv("AWS_SQS_DLQ_URL", "")
    cleaned = 0
    for q_url in [u for u in (queue_url, dlq_url) if u]:
        for _ in range(5):
            polled = sqs.receive_message(QueueUrl=q_url, MaxNumberOfMessages=10, WaitTimeSeconds=1).get("Messages", [])
            if not polled:
                break
            for m in polled:
                body = m.get("Body", "")
                if marker in body:
                    sqs.delete_message(QueueUrl=q_url, ReceiptHandle=m["ReceiptHandle"])
                    cleaned += 1
                else:
                    sqs.change_message_visibility(QueueUrl=q_url, ReceiptHandle=m["ReceiptHandle"], VisibilityTimeout=0)
    purged_in_flight = False
    if cleaned < len(sent_ids):
        try:
            sqs.purge_queue(QueueUrl=queue_url)
            purged_in_flight = True
        except Exception:
            pass

    metric_res = cw.get_metric_data(
        MetricDataQueries=[{
            "Id": "errs",
            "MetricStat": {
                "Metric": {
                    "Namespace": "StrandsOps/FestiveOrders",
                    "MetricName": "OrderProcessingErrors",
                    "Dimensions": [{"Name": "Service", "Value": os.getenv("AWS_ECS_SERVICE", "festive-order-worker")}],
                },
                "Period": 60,
                "Stat": "Sum",
            },
        }],
        StartTime=datetime.now(timezone.utc) - timedelta(minutes=5),
        EndTime=datetime.now(timezone.utc) + timedelta(minutes=1),
    ).get("MetricDataResults", [])
    err_sum = sum(metric_res[0].get("Values", [])) if metric_res else 0.0

    return {
        "marker": marker,
        "sent_malformed_messages": len(sent_ids),
        "logged_error_attempts_per_message": matched_by_msg,
        "total_logged_repeated_failures": sum(matched_by_msg.values()),
        "cloudwatch_order_processing_errors_5m": err_sum,
        "cleaned_test_messages": cleaned,
        "purged_in_flight_queue": purged_in_flight,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate sustained traffic, repeated failures, and recovery thresholds")
    parser.add_argument("--sustained-count", type=int, default=65)
    parser.add_argument("--rate", type=float, default=2.0)
    parser.add_argument("--failure-count", type=int, default=3)
    parser.add_argument("--failure-wait-seconds", type=int, default=75)
    parser.add_argument("--yes", action="store_true")
    args = parser.parse_args()

    allowed_cluster = os.getenv("STRANDSOPS_ALLOWED_CLUSTER", "strandops-hackathon")
    cluster = os.getenv("AWS_ECS_CLUSTER", "strandops-hackathon")
    if cluster != allowed_cluster:
        raise SystemExit(f"Refusing cluster {cluster}; expected {allowed_cluster}")

    if not args.yes:
        reply = input(
            f"Run sustained load ({args.sustained_count} orders) + {args.failure_count} controlled failures on sandbox? Type YES: "
        ).strip()
        if reply != "YES":
            return 1

    region = os.getenv("AWS_REGION", "us-east-1")
    queue_url = os.environ["AWS_SQS_QUEUE_URL"]
    orders_table = os.getenv("AWS_ORDERS_TABLE", "strandops-orders")
    log_group = os.getenv("AWS_CLOUDWATCH_LOG_GROUP", "/strandops/order-worker")

    sustained = run_sustained_load(queue_url, orders_table, region, count=args.sustained_count, rate=args.rate)
    failures = run_controlled_repeated_failures(
        queue_url,
        log_group,
        region,
        failure_count=args.failure_count,
        wait_seconds=args.failure_wait_seconds,
    )
    report = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "sustained_traffic": sustained,
        "controlled_repeated_failures": failures,
    }
    out_dir = REPO_ROOT / "benchmarks"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"workload-validation-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}.json"
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps({"report_path": str(out_path), **report}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
