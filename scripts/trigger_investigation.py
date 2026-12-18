"""Developer-only manual incident SQS trigger for isolated ECS agent testing."""
from __future__ import annotations

import argparse
import json
import os
import uuid
from datetime import datetime, timezone

import boto3


def main() -> int:
    parser = argparse.ArgumentParser(description="Send a manual test incident to strandops-incidents SQS queue")
    parser.add_argument("--incidents-queue-url", default=os.getenv("AWS_INCIDENTS_QUEUE_URL", ""))
    parser.add_argument("--alarm-name", default=os.getenv("AWS_ALARM_NAME", "strandops-order-backlog"))
    parser.add_argument("--reason", default="Manual developer investigation trigger")
    args = parser.parse_args()

    if not args.incidents_queue_url:
        print(json.dumps({"error": "Set AWS_INCIDENTS_QUEUE_URL or pass --incidents-queue-url"}))
        return 1

    payload = {
        "incident_id": f"MANUAL-{uuid.uuid4().hex[:6].upper()}",
        "alarm_name": args.alarm_name,
        "state": "ALARM",
        "reason": args.reason,
        "trigger_source": "developer-manual-trigger",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    sqs = boto3.Session(region_name=os.getenv("AWS_REGION", "us-east-1")).client("sqs")
    resp = sqs.send_message(QueueUrl=args.incidents_queue_url, MessageBody=json.dumps(payload))
    print(json.dumps({"sent": True, "sqs_message_id": resp.get("MessageId"), "payload": payload}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
