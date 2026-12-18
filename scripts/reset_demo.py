"""Operator sandbox reset helper for StrandsOps 2.0.

Restores `festive-order-worker` to `KNOWN_GOOD_TASK_DEFINITION_ARN` with
`desiredCount=1`, inspects remaining SQS/DLQ counts, and optionally waits for
CloudWatch alarm `strandops-order-backlog` to return to `OK`.
"""
from __future__ import annotations

import argparse
import json
import os
import time

import boto3


def main() -> int:
    parser = argparse.ArgumentParser(description="Reset StrandsOps 2.0 AWS sandbox to healthy baseline")
    parser.add_argument("--cluster", default=os.getenv("AWS_ECS_CLUSTER", "strandops-hackathon"))
    parser.add_argument("--service", default=os.getenv("AWS_ECS_SERVICE", "festive-order-worker"))
    parser.add_argument("--known-good-task-def", default=os.getenv("KNOWN_GOOD_TASK_DEFINITION_ARN", ""))
    parser.add_argument("--queue-url", default=os.getenv("AWS_SQS_QUEUE_URL", ""))
    parser.add_argument("--alarm-name", default=os.getenv("AWS_ALARM_NAME", "strandops-order-backlog"))
    parser.add_argument("--wait-ok", action="store_true", help="Poll until CloudWatch alarm returns to OK")
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--yes", action="store_true", help="Confirm reset action")
    args = parser.parse_args()

    allowed_cluster = os.getenv("STRANDSOPS_ALLOWED_CLUSTER", "strandops-hackathon")
    allowed_service = os.getenv("STRANDSOPS_ALLOWED_SERVICE", "festive-order-worker")
    if args.cluster != allowed_cluster or args.service != allowed_service:
        print(json.dumps({"error": "Refusing reset outside sandbox allowlist."}))
        return 1
    if not args.known_good_task_def:
        print(json.dumps({"error": "KNOWN_GOOD_TASK_DEFINITION_ARN is required."}))
        return 1

    if not args.yes:
        reply = input(
            f"Reset {args.cluster}/{args.service} to {args.known_good_task_def} (desiredCount=1)? Type YES: "
        ).strip()
        if reply != "YES":
            print("Aborted.")
            return 1

    region = os.getenv("AWS_REGION", "us-east-1")
    session = boto3.Session(region_name=region)
    ecs = session.client("ecs")
    cw = session.client("cloudwatch")
    sqs = session.client("sqs")

    upd = ecs.update_service(
        cluster=args.cluster,
        service=args.service,
        taskDefinition=args.known_good_task_def,
        desiredCount=1,
    )
    deadline_ecs = time.monotonic() + args.timeout
    ecs_stable = False
    while time.monotonic() <= deadline_ecs:
        desc = ecs.describe_services(cluster=args.cluster, services=[args.service])
        svcs = desc.get("services", [])
        if svcs:
            s = svcs[0]
            deps = s.get("deployments", [])
            if (
                s.get("taskDefinition") == args.known_good_task_def
                and len(deps) == 1
                and deps[0].get("rolloutState") == "COMPLETED"
                and s.get("runningCount") == s.get("desiredCount") == 1
            ):
                ecs_stable = True
                break
        time.sleep(5)

    out = {
        "ecs_reset_request_id": upd.get("ResponseMetadata", {}).get("RequestId"),
        "task_definition": args.known_good_task_def,
        "desired_count": 1,
        "ecs_stabilized": ecs_stable,
    }

    if args.queue_url:
        attrs = sqs.get_queue_attributes(
            QueueUrl=args.queue_url,
            AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
        ).get("Attributes", {})
        out["queue_attributes"] = attrs

    if args.wait_ok:
        deadline = time.monotonic() + args.timeout
        alarm_state = "UNKNOWN"
        while time.monotonic() <= deadline:
            res = cw.describe_alarms(AlarmNames=[args.alarm_name])
            alarms = res.get("MetricAlarms", [])
            alarm_state = alarms[0].get("StateValue", "UNKNOWN") if alarms else "NOT_FOUND"
            if alarm_state == "OK":
                break
            time.sleep(10)
        out["alarm_state"] = alarm_state

    print(json.dumps(out, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
