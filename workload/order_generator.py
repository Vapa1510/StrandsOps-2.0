"""Synthetic Festive Order Generator for StrandsOps 2.0.

Generates realistic Indian festive commerce orders (`GIFT-XXXX`), writes
initial `PENDING` records to DynamoDB (`strandops-orders`), and enqueues them
onto SQS (`strandops-festive-orders`). Also supports single canary order
submission and DynamoDB completion verification.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional

import boto3

FESTIVE_CATALOG = [
    ("Diwali Royal Mithai Hamper", 1499),
    ("Handcrafted Brass Diya Set (6 pcs)", 899),
    ("Dry Fruit & Saffron Gift Box", 2299),
    ("Festive Kurta & Dupatta Combo", 3499),
    ("Artisan Silver-Plated Thali", 4999),
    ("Premium Filter Coffee Gift Tin", 1199),
]


def build_order(
    run_id: str,
    seq: int = 1,
    is_canary: bool = False,
    rng: Optional[random.Random] = None,
) -> Dict[str, Any]:
    r = rng or random
    product, unit_price = r.choice(FESTIVE_CATALOG)
    qty = 1 if is_canary else r.randint(1, 3)
    prefix = "CANARY" if is_canary else "GIFT"
    suffix = uuid.uuid4().hex[:6].upper()
    return {
        "order_id": f"{prefix}-{seq:03d}-{suffix}",
        "run_id": run_id,
        "product": product,
        "quantity": qty,
        "amount_inr": unit_price * qty,
        "currency": "INR",
        "status": "PENDING",
        "is_canary": is_canary,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def submit_orders(
    queue_url: str,
    orders_table_name: str,
    count: int = 10,
    rate_per_sec: float = 2.0,
    run_id: Optional[str] = None,
    region_name: Optional[str] = None,
    sqs_client: Any = None,
    dynamodb_resource: Any = None,
    is_canary: bool = False,
) -> Dict[str, Any]:
    resolved_run = run_id or f"run-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:4]}"
    region = region_name or os.getenv("AWS_REGION", "us-east-1")
    session = boto3.Session(region_name=region)
    sqs = sqs_client or session.client("sqs")
    ddb = dynamodb_resource or session.resource("dynamodb")
    table = ddb.Table(orders_table_name)

    interval = 1.0 / max(rate_per_sec, 0.1) if count > 1 else 0.0
    submitted: List[Dict[str, Any]] = []
    started = time.perf_counter()

    for idx in range(1, count + 1):
        order = build_order(run_id=resolved_run, seq=idx, is_canary=is_canary)
        ddb_item = {
            **order,
            "amount_inr": Decimal(str(order["amount_inr"])),
            "updated_at": order["created_at"],
        }
        table.put_item(Item=ddb_item)
        resp = sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(order))
        submitted.append({
            "order_id": order["order_id"],
            "amount_inr": order["amount_inr"],
            "sqs_message_id": resp.get("MessageId"),
        })
        if idx < count and interval > 0:
            time.sleep(interval)

    elapsed = round(time.perf_counter() - started, 2)
    return {
        "run_id": resolved_run,
        "submitted_count": len(submitted),
        "total_value_inr": sum(int(o["amount_inr"]) for o in submitted),
        "elapsed_seconds": elapsed,
        "orders": submitted,
    }


def wait_for_canary_completion(
    order_id: str,
    orders_table_name: str,
    timeout_seconds: int = 45,
    poll_interval: float = 2.0,
    region_name: Optional[str] = None,
    dynamodb_resource: Any = None,
) -> Dict[str, Any]:
    region = region_name or os.getenv("AWS_REGION", "us-east-1")
    ddb = dynamodb_resource or boto3.Session(region_name=region).resource("dynamodb")
    table = ddb.Table(orders_table_name)
    deadline = time.monotonic() + timeout_seconds

    last_status = "PENDING"
    while time.monotonic() <= deadline:
        resp = table.get_item(Key={"order_id": order_id})
        item = resp.get("Item") or {}
        last_status = item.get("status", "UNKNOWN")
        if last_status == "COMPLETED":
            return {
                "completed": True,
                "order_id": order_id,
                "status": "COMPLETED",
                "worker_revision": item.get("worker_revision"),
                "processed_at": item.get("processed_at"),
            }
        if last_status == "FAILED":
            return {
                "completed": False,
                "order_id": order_id,
                "status": "FAILED",
                "error_type": item.get("last_error_type"),
                "error_message": item.get("last_error_message"),
            }
        time.sleep(poll_interval)

    return {
        "completed": False,
        "order_id": order_id,
        "status": last_status,
        "error": f"Canary order {order_id} did not complete within {timeout_seconds}s",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate synthetic festive orders into DynamoDB + SQS")
    parser.add_argument("--queue-url", default=os.getenv("ORDER_QUEUE_URL") or os.getenv("AWS_SQS_QUEUE_URL", ""))
    parser.add_argument("--orders-table", default=os.getenv("ORDERS_TABLE_NAME") or os.getenv("AWS_ORDERS_TABLE", "strandops-orders"))
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--rate", type=float, default=2.0, help="Orders per second")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--canary", action="store_true", help="Submit a single canary order and wait for completion")
    parser.add_argument("--timeout", type=int, default=45)
    args = parser.parse_args()

    if not args.queue_url:
        print(json.dumps({"error": "Provide --queue-url or set AWS_SQS_QUEUE_URL"}))
        return 1

    if args.canary:
        res = submit_orders(
            queue_url=args.queue_url,
            orders_table_name=args.orders_table,
            count=1,
            run_id=args.run_id or "canary-probe",
            is_canary=True,
        )
        oid = res["orders"][0]["order_id"]
        outcome = wait_for_canary_completion(oid, args.orders_table, timeout_seconds=args.timeout)
        print(json.dumps({"submission": res, "verification": outcome}, indent=2, default=str))
        return 0 if outcome.get("completed") else 1

    res = submit_orders(
        queue_url=args.queue_url,
        orders_table_name=args.orders_table,
        count=args.count,
        rate_per_sec=args.rate,
        run_id=args.run_id,
    )
    print(json.dumps(res, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
