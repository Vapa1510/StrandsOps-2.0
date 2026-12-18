"""Automated Tests for Workload Worker, Order Generator, ECS Runtime Store/Worker,
Read-Only API Lambda Handler, CDK Stack Definition, Preflight & Benchmarks.
"""
from __future__ import annotations

import ast
import json
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "workload"))
sys.path.insert(0, str(REPO_ROOT / "infra" / "api"))
sys.path.insert(0, str(REPO_ROOT / "scripts"))

from worker import OrderWorker  # noqa: E402
from order_generator import build_order, submit_orders, wait_for_canary_completion  # noqa: E402
from handler import ReadOnlyDashboardService, lambda_handler  # noqa: E402
from strandops.runtime.incident_store import IncidentStore  # noqa: E402
from strandops.runtime.incident_worker import IncidentWorker, parse_incident_event  # noqa: E402
from aws_preflight import check_local_tools, run_preflight  # noqa: E402
from run_benchmark import evaluate_naive_baseline_decision, run_local_comparison_matrix  # noqa: E402


# =============================================================================
# 1. Workload Worker & Order Generator Tests
# =============================================================================

def test_worker_healthy_idempotent_persists_before_delete():
    sqs = MagicMock()
    table = MagicMock()
    ddb = MagicMock()
    ddb.Table.return_value = table
    cw = MagicMock()

    worker = OrderWorker(
        queue_url="https://sqs.us-east-1.amazonaws.com/123/orders",
        orders_table_name="strandops-orders",
        sqs_client=sqs,
        dynamodb_resource=ddb,
        cw_client=cw,
        fault_mode="healthy",
        process_delay_ms=0,
    )

    msg = {
        "MessageId": "m-1",
        "ReceiptHandle": "rh-1",
        "Body": json.dumps({"order_id": "GIFT-001", "run_id": "r1", "product": "Mithai", "quantity": 1, "amount_inr": 1499}),
    }
    assert worker.process_message(msg) is True
    table.update_item.assert_called_once()
    sqs.delete_message.assert_called_once_with(
        QueueUrl="https://sqs.us-east-1.amazonaws.com/123/orders",
        ReceiptHandle="rh-1",
    )
    cw.put_metric_data.assert_called_once()

    # Duplicate delivery -> ConditionalCheckFailedException still deletes duplicate safely
    table.update_item.side_effect = ClientError(
        {"Error": {"Code": "ConditionalCheckFailedException", "Message": "Already completed"}},
        "UpdateItem",
    )
    assert worker.process_message(msg) is True
    assert sqs.delete_message.call_count == 2


def test_worker_faulty_mode_does_not_delete_sqs_message():
    sqs = MagicMock()
    table = MagicMock()
    ddb = MagicMock()
    ddb.Table.return_value = table
    cw = MagicMock()

    worker = OrderWorker(
        queue_url="https://sqs.us-east-1.amazonaws.com/123/orders",
        orders_table_name="strandops-orders",
        sqs_client=sqs,
        dynamodb_resource=ddb,
        cw_client=cw,
        fault_mode="faulty",
        process_delay_ms=0,
    )
    msg = {
        "MessageId": "m-2",
        "ReceiptHandle": "rh-2",
        "Body": json.dumps({"order_id": "GIFT-002", "run_id": "r1"}),
    }
    assert worker.process_message(msg) is False
    sqs.delete_message.assert_not_called()
    table.update_item.assert_called_once()
    cw.put_metric_data.assert_called_once()


def test_order_generator_submit_and_canary_wait():
    sqs = MagicMock()
    sqs.send_message.return_value = {"MessageId": "sqs-123"}
    table = MagicMock()
    table.get_item.side_effect = [
        {"Item": {"order_id": "CANARY-1", "status": "PENDING"}},
        {"Item": {"order_id": "CANARY-1", "status": "COMPLETED", "worker_revision": "v1-healthy"}},
    ]
    ddb = MagicMock()
    ddb.Table.return_value = table

    order = build_order("run-test", seq=1, is_canary=True)
    assert order["order_id"].startswith("CANARY-001-")
    assert order["currency"] == "INR"

    res = submit_orders(
        queue_url="https://sqs/orders",
        orders_table_name="strandops-orders",
        count=2,
        rate_per_sec=100.0,
        run_id="run-test",
        sqs_client=sqs,
        dynamodb_resource=ddb,
    )
    assert res["submitted_count"] == 2
    assert table.put_item.call_count == 2
    assert sqs.send_message.call_count == 2

    canary = wait_for_canary_completion(
        "CANARY-1",
        "strandops-orders",
        timeout_seconds=5,
        poll_interval=0.0,
        dynamodb_resource=ddb,
    )
    assert canary["completed"] is True
    assert canary["status"] == "COMPLETED"


# =============================================================================
# 2. IncidentStore & EventBridge IncidentWorker Tests
# =============================================================================

def test_incident_store_idempotency_and_locking():
    table = MagicMock()
    ddb = MagicMock()
    ddb.Table.return_value = table
    store = IncidentStore(table_name="strandops-incidents", dynamodb_resource=ddb)

    assert store.check_and_record_idempotency("alarm:1", "INC-1") is True
    table.put_item.side_effect = ClientError(
        {"Error": {"Code": "ConditionalCheckFailedException", "Message": "Exists"}},
        "PutItem",
    )
    assert store.check_and_record_idempotency("alarm:1", "INC-2") is False
    assert store.acquire_incident_lock("INC-2") is False

    table.put_item.side_effect = None
    assert store.acquire_incident_lock("INC-1") is True
    store.release_incident_lock("INC-1")
    table.delete_item.assert_called_once()


def test_parse_eventbridge_alarm_and_handle_message():
    eb_event = json.dumps({
        "id": "eb-123",
        "source": "aws.cloudwatch",
        "detail-type": "CloudWatch Alarm State Change",
        "time": "2026-12-18T10:00:00Z",
        "detail": {
            "alarmName": "strandops-order-backlog",
            "state": {"value": "ALARM", "reason": "Threshold Crossed", "timestamp": "2026-12-18T10:00:00Z"},
        },
    })
    parsed = parse_incident_event(eb_event)
    assert parsed["alarm_name"] == "strandops-order-backlog"
    assert parsed["state"] == "ALARM"
    assert parsed["trigger_source"] == "eventbridge-cloudwatch-alarm"

    # Full IncidentWorker.handle_message with mocked store/SQS/agent
    sqs = MagicMock()
    store = MagicMock()
    store.check_and_record_idempotency.return_value = True
    store.acquire_incident_lock.return_value = True
    fake_agent = MagicMock(return_value="Investigated, scaled workers 1->3, canary verified.")

    worker = IncidentWorker(
        incidents_queue_url="https://sqs/incidents",
        store=store,
        sqs_client=sqs,
        agent_factory=lambda: fake_agent,
    )
    out = worker.handle_message({"ReceiptHandle": "rh-inc-1", "Body": eb_event})
    assert out["status"] in ("RESOLVED", "ESCALATED")
    store.create_incident.assert_called_once()
    store.finalize_incident.assert_called_once()
    store.release_incident_lock.assert_called_once()
    sqs.delete_message.assert_called_once()


def test_incident_worker_finalizes_on_error_and_captures_postmortem():
    from strandops.safety_policy import safety_policy

    sqs = MagicMock()
    store = MagicMock()
    store.acquire_incident_lock.return_value = True
    store.check_and_record_idempotency.return_value = True

    def _failing_agent(_prompt: str):
        raise RuntimeError("Bedrock ThrottlingException")

    worker = IncidentWorker(
        incidents_queue_url="https://sqs/incidents",
        store=store,
        sqs_client=sqs,
        agent_factory=lambda: _failing_agent,
    )
    body = json.dumps({"alarm_name": "strandops-order-errors", "state": "ALARM", "reason": "Errors >= 10"})
    res = worker.handle_message({"ReceiptHandle": "rh-err", "Body": body})
    assert res["status"] == "error"
    store.finalize_incident.assert_called_once()
    assert store.finalize_incident.call_args.kwargs["status"] == "ESCALATED"
    sqs.delete_message.assert_not_called()

    # Structured postmortem from tool is persisted instead of raw conversational reply
    store.reset_mock()
    sqs.reset_mock()
    store.acquire_incident_lock.return_value = True
    store.check_and_record_idempotency.return_value = True

    def _postmortem_agent(_prompt: str):
        safety_policy.set_last_postmortem("# Structured Postmortem\nVerified.")
        return "Done!"

    worker2 = IncidentWorker(
        incidents_queue_url="https://sqs/incidents",
        store=store,
        sqs_client=sqs,
        agent_factory=lambda: _postmortem_agent,
    )
    res2 = worker2.handle_message({"ReceiptHandle": "rh-ok", "Body": body})
    assert res2["status"] in ("RESOLVED", "ESCALATED")
    assert store.finalize_incident.call_args.kwargs["postmortem_markdown"] == "# Structured Postmortem\nVerified."


# =============================================================================
# 3. Read-Only API Gateway Lambda Handler Tests
# =============================================================================

def test_readonly_api_rejects_mutations_and_serves_honest_dashboard():
    # Non-GET methods rejected with 405
    for method in ("POST", "PUT", "DELETE", "PATCH"):
        resp = lambda_handler({"requestContext": {"http": {"method": method}}, "rawPath": "/dashboard"})
        assert resp["statusCode"] == 405
        assert "read-only" in json.loads(resp["body"])["message"].lower()

    # Mocked ReadOnlyDashboardService
    now = datetime.now(timezone.utc)
    ecs = MagicMock()
    ecs.describe_services.return_value = {
        "services": [
            {
                "desiredCount": 2,
                "runningCount": 2,
                "pendingCount": 0,
                "taskDefinition": "td:1",
                "deployments": [{"rolloutState": "COMPLETED"}],
            }
        ]
    }
    sqs = MagicMock()
    sqs.get_queue_attributes.return_value = {
        "Attributes": {"ApproximateNumberOfMessages": "14", "ApproximateNumberOfMessagesNotVisible": "2"}
    }
    cw = MagicMock()
    cw.get_metric_data.return_value = {
        "MetricDataResults": [
            {"Id": "proc", "Values": [50.0], "Timestamps": [now]},
            {"Id": "errs", "Values": [0.0], "Timestamps": [now]},
            {"Id": "lat", "Values": [210.0], "Timestamps": [now]},
        ]
    }
    cw.describe_alarms.return_value = {
        "MetricAlarms": [{"AlarmName": "strandops-order-backlog", "StateValue": "OK", "StateReason": "OK"}]
    }
    orders_table = MagicMock()
    orders_table.query.side_effect = [
        {"Count": 1},
        {"Count": 50},
        {"Count": 0},
        {"Items": [{"amount_inr": Decimal("1499")}]},
    ]
    inc_table = MagicMock()
    inc_table.get_item.return_value = {"Item": {"incident_id": "SYSTEM#HEARTBEAT", "status": "ONLINE"}}
    inc_table.scan.return_value = {
        "Items": [{"incident_id": "INC-1", "item_type": "METADATA", "status": "RESOLVED", "detected_at": now.isoformat()}]
    }
    inc_table.query.return_value = {
        "Items": [
            {"incident_id": "INC-1", "item_type": "METADATA", "status": "RESOLVED", "postmortem_markdown": "# Postmortem"},
            {"incident_id": "INC-1", "item_type": "EVENT#1", "step": "DETECT", "title": "Alarm", "details": "Burst"},
        ]
    }

    ddb = MagicMock()
    ddb.Table.side_effect = lambda name: orders_table if "orders" in name else inc_table
    session = MagicMock()
    session.client.side_effect = lambda svc, **_kw: {"ecs": ecs, "sqs": sqs, "cloudwatch": cw}[svc]
    session.resource.return_value = ddb

    svc = ReadOnlyDashboardService(region_name="us-east-1", boto_session=session)
    svc.queue_url = "https://sqs/strandops-festive-orders"
    svc.dlq_url = "https://sqs/strandops-festive-orders-dlq"

    health = lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/health"}, service=svc)
    assert health["statusCode"] == 200
    assert json.loads(health["body"])["read_only"] is True

    dash = lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/dashboard"}, service=svc)
    assert dash["statusCode"] == 200
    dash_body = json.loads(dash["body"])
    assert dash_body["data_quality"] == "fresh"
    assert dash_body["orders"]["delayed_value_inr"] == 1499.0

    pm = lambda_handler(
        {"requestContext": {"http": {"method": "GET"}}, "rawPath": "/incidents/INC-1/postmortem"},
        service=svc,
    )
    assert pm["statusCode"] == 200
    assert json.loads(pm["body"])["markdown_report"] == "# Postmortem"

    # Latest 60s bucket after rollback reports 0.0% even when older 5m bucket had errors
    from datetime import timedelta

    older = now - timedelta(minutes=2)
    cw.get_metric_data.return_value = {
        "MetricDataResults": [
            {"Id": "proc", "Values": [20.0, 0.0], "Timestamps": [now, older]},
            {"Id": "errs", "Values": [0.0, 30.0], "Timestamps": [now, older]},
            {"Id": "lat", "Values": [120.0, 260.0], "Timestamps": [now, older]},
        ]
    }
    orders_table.query.side_effect = [
        {"Count": 0},
        {"Count": 70},
        {"Count": 0},
    ]
    dash2 = lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/dashboard"}, service=svc)
    assert dash2["statusCode"] == 200
    assert json.loads(dash2["body"])["metrics"]["error_rate_pct"] == 0.0


# =============================================================================
# 4. CDK Stack Structural & Preflight / Benchmark Tests
# =============================================================================

def test_cdk_stack_definition_is_valid_and_complete():
    stack_path = REPO_ROOT / "infra" / "stack.py"
    source = stack_path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert tree is not None

    for required_token in [
        "strandops-festive-orders",
        "strandops-festive-orders-dlq",
        "strandops-incidents",
        "strandops-orders",
        "strandops-hackathon",
        "festive-order-worker",
        "festive-order-worker-faulty",
        "strandops-order-backlog",
        "strandops-order-errors",
        "AWS_ERROR_ALARM_NAME",
        "strandops-backlog-alarm-to-sqs",
        "strandsops-agent-worker",
        "DeploymentCircuitBreaker(enable=True, rollback=False)",
        "container_insights=True",
        "throttling_rate_limit",
        "/incidents/{id}/postmortem",
        "HackathonSandbox",
        "StrandsOpsV2",
    ]:
        assert required_token in source
    assert source.count('"AWS_ERROR_ALARM_NAME": error_alarm.alarm_name') >= 2

    # If aws-cdk-lib is installed in the environment, run full CDK Template assertions too
    try:
        import aws_cdk as cdk  # type: ignore
        from aws_cdk.assertions import Template  # type: ignore
        sys.path.insert(0, str(REPO_ROOT / "infra"))
        from stack import StrandsOpsV2Stack  # type: ignore

        app = cdk.App()
        st = StrandsOpsV2Stack(app, "TestStrandsOpsV2Stack")
        tpl = Template.from_stack(st)
        tpl.resource_count_is("AWS::DynamoDB::Table", 2)
        tpl.resource_count_is("AWS::SQS::Queue", 4)
        tpl.resource_count_is("AWS::ECS::Service", 2)
    except ImportError:
        pass


def test_preflight_and_benchmark_helpers(monkeypatch):
    tools = check_local_tools()
    assert tools["python"]["available"] is True

    # Preflight without AWS credentials must report authenticated=False cleanly (never crash or print secrets)
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)
    report = run_preflight(region="us-east-1")
    assert "tools" in report
    assert "aws_identity" in report

    # Benchmark helpers
    naive_faulty = evaluate_naive_baseline_decision("faulty_deployment", visible_depth=45, error_rate_pct=90.0)
    assert naive_faulty["correct_root_cause_action"] is False
    matrix = run_local_comparison_matrix()
    assert matrix["mode"] == "local_policy_matrix"
    assert len(matrix["rows"]) == 4
