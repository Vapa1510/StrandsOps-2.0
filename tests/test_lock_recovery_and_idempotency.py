"""Tests for agent termination/crash lock recovery, idempotency, and API request bounds."""
from __future__ import annotations

import json
import time
from typing import Any, Dict
from unittest.mock import MagicMock

from botocore.exceptions import ClientError

from infra.api.handler import ReadOnlyDashboardService, lambda_handler
from strandops.runtime.incident_store import IncidentStore
from strandops.runtime.incident_worker import IncidentWorker


class _InMemoryIncidentTable:
    """Minimal DynamoDB Table double enforcing conditional lock & idempotency invariants."""

    def __init__(self) -> None:
        self.items: Dict[tuple[str, str], Dict[str, Any]] = {}

    @staticmethod
    def _cond_failed(op: str) -> ClientError:
        return ClientError(
            {"Error": {"Code": "ConditionalCheckFailedException", "Message": "Condition failed"}},
            op,
        )

    def put_item(self, **kwargs: Any) -> Dict[str, Any]:
        item = dict(kwargs["Item"])
        key = (item["incident_id"], item["item_type"])
        existing = self.items.get(key)
        cond = kwargs.get("ConditionExpression", "")
        vals = kwargs.get("ExpressionAttributeValues", {})

        if "owner_incident_id = :owner" in cond and existing is not None:
            now = int(vals[":now"])
            owner = vals[":owner"]
            if int(existing.get("expires_at", 0)) >= now and existing.get("owner_incident_id") != owner:
                raise self._cond_failed("PutItem")
        elif "#st = :in_progress" in cond and existing is not None:
            now = int(vals[":now"])
            if int(existing.get("expires_at", 0)) >= now and existing.get("status") != "IN_PROGRESS":
                raise self._cond_failed("PutItem")
        elif "attribute_not_exists(incident_id)" in cond and existing is not None:
            now = int(vals[":now"])
            if int(existing.get("expires_at", 0)) >= now:
                raise self._cond_failed("PutItem")

        self.items[key] = item
        return {}

    def update_item(self, **kwargs: Any) -> Dict[str, Any]:
        key_dict = kwargs["Key"]
        key = (key_dict["incident_id"], key_dict["item_type"])
        existing = self.items.get(key)
        cond = kwargs.get("ConditionExpression", "")
        vals = kwargs.get("ExpressionAttributeValues", {})

        if "owner_incident_id = :owner" in cond:
            if not existing or existing.get("owner_incident_id") != vals[":owner"] or int(existing.get("expires_at", 0)) < int(vals[":now"]):
                raise self._cond_failed("UpdateItem")
            existing["expires_at"] = vals[":new_exp"]
            existing["renewed_at"] = vals[":renewed_at"]
            return {}

        if "linked_incident_id = :inc" in cond:
            if not existing or existing.get("linked_incident_id") != vals[":inc"]:
                raise self._cond_failed("UpdateItem")
            existing["status"] = vals[":resolved"]
            existing["expires_at"] = vals[":new_exp"]
            existing["resolved_at"] = vals[":now"]
            return {}

        if existing is None:
            existing = dict(key_dict)
            self.items[key] = existing
        for k, v in vals.items():
            field = k.lstrip(":")
            if field == "status":
                existing["status"] = v
            elif field == "now":
                existing["updated_at"] = v
        return {}

    def get_item(self, **kwargs: Any) -> Dict[str, Any]:
        key = (kwargs["Key"]["incident_id"], kwargs["Key"]["item_type"])
        item = self.items.get(key)
        return {"Item": dict(item)} if item is not None else {}

    def delete_item(self, **kwargs: Any) -> Dict[str, Any]:
        key = (kwargs["Key"]["incident_id"], kwargs["Key"]["item_type"])
        existing = self.items.get(key)
        cond = kwargs.get("ConditionExpression", "")
        vals = kwargs.get("ExpressionAttributeValues", {})

        if "owner_incident_id = :owner" in cond:
            if not existing or existing.get("owner_incident_id") != vals[":owner"]:
                raise self._cond_failed("DeleteItem")
        if "linked_incident_id = :inc" in cond:
            if not existing or existing.get("linked_incident_id") != vals[":inc"] or existing.get("status") == vals[":resolved"]:
                raise self._cond_failed("DeleteItem")

        self.items.pop(key, None)
        return {}


def _make_store_with_table(table: _InMemoryIncidentTable) -> IncidentStore:
    ddb = MagicMock()
    ddb.Table.return_value = table
    return IncidentStore(table_name="strandops-incidents", dynamodb_resource=ddb)


def _alarm_body(event_id: str = "eb-term-1") -> str:
    return json.dumps({
        "id": event_id,
        "source": "aws.cloudwatch",
        "detail-type": "CloudWatch Alarm State Change",
        "region": "us-east-1",
        "time": "2026-12-19T12:00:00Z",
        "detail": {
            "alarmName": "strandops-order-backlog",
            "state": {"value": "ALARM", "reason": "Backlog >= 30", "timestamp": "2026-12-19T12:00:00Z"},
        },
    })


def test_sigterm_mid_remediation_releases_lock_preserves_sqs_and_recovers_on_redelivery(monkeypatch):
    from strandops.safety_policy import safety_policy

    table = _InMemoryIncidentTable()
    store_a = _make_store_with_table(table)
    sqs_a = MagicMock()

    worker_a = IncidentWorker(
        incidents_queue_url="https://sqs/incidents",
        store=store_a,
        sqs_client=sqs_a,
    )

    def _interrupted_agent(_prompt: str):
        worker_a.stop_event.set()  # Simulate SIGTERM arriving during remediation
        return "Partial diagnosis before shutdown"

    worker_a.agent_factory = lambda: _interrupted_agent
    res_a = worker_a.handle_message({"ReceiptHandle": "rh-1", "Body": _alarm_body()})
    assert res_a["status"] == "interrupted"
    sqs_a.delete_message.assert_not_called()
    assert (IncidentStore.LOCK_PK, IncidentStore.LOCK_SK) not in table.items

    # Redelivered message within dedupe TTL must NOT be dropped; worker_b recovers and resolves
    store_b = _make_store_with_table(table)
    sqs_b = MagicMock()
    fresh_snap = {
        "data_quality": "fresh",
        "ecs": {
            "status": "ok",
            "desired_count": 2,
            "running_count": 2,
            "deployment_in_progress": False,
            "all_running_tasks_match_active": True,
            "matches_known_good": True,
        },
        "metrics": {"error_rate_pct": 0.0},
        "sqs": {"dlq_count": 0},
        "orders": {"completed": 10},
    }
    fake_provider = MagicMock()
    fake_provider.live_telemetry_snapshot.return_value = fresh_snap
    monkeypatch.setattr("strandops.runtime.incident_worker.get_cloud_provider", lambda: fake_provider)

    def _resolving_agent(_prompt: str):
        safety_policy.record_verification_result({
            "source": "aws-live",
            "all_recovered": True,
            "stability": "STABLE",
            "verification_checkpoints": 3,
            "checkpoints_passed": 3,
            "checkpoints_failed": 0,
            "distinct_metric_observations": 2,
            "queue_draining": True,
            "canary_verification": {"executed": True, "passed": True, "order_id": "CANARY-REC1"},
            "orders_reconciliation": {"reconciled": True, "pending": 0, "failed": 0},
            "dlq_unrecovered_count": 0,
        })
        return "Scaled and verified recovery."

    worker_b = IncidentWorker(
        incidents_queue_url="https://sqs/incidents",
        store=store_b,
        sqs_client=sqs_b,
        agent_factory=lambda: _resolving_agent,
    )
    res_b = worker_b.handle_message({"ReceiptHandle": "rh-2", "Body": _alarm_body()})
    assert res_b["status"] == "RESOLVED"
    sqs_b.delete_message.assert_called_once_with(QueueUrl="https://sqs/incidents", ReceiptHandle="rh-2")

    # Subsequent duplicate alarm replay AFTER RESOLVED must be deduplicated & deleted
    sqs_c = MagicMock()
    worker_c = IncidentWorker(
        incidents_queue_url="https://sqs/incidents",
        store=_make_store_with_table(table),
        sqs_client=sqs_c,
        agent_factory=lambda: _resolving_agent,
    )
    res_c = worker_c.handle_message({"ReceiptHandle": "rh-3", "Body": _alarm_body()})
    assert res_c["status"] == "deduplicated"
    sqs_c.delete_message.assert_called_once_with(QueueUrl="https://sqs/incidents", ReceiptHandle="rh-3")


def test_abrupt_crash_expired_lock_takeover_and_in_progress_idempotency_recovery(monkeypatch):
    from strandops.safety_policy import safety_policy

    table = _InMemoryIncidentTable()
    # Simulate dead worker that suffered SIGKILL mid-flight: expired lock + lingering IN_PROGRESS idempotency
    expired_ts = int(time.time()) - 10
    future_ts = int(time.time()) + 600
    table.items[(IncidentStore.LOCK_PK, IncidentStore.LOCK_SK)] = {
        "incident_id": IncidentStore.LOCK_PK,
        "item_type": IncidentStore.LOCK_SK,
        "owner_incident_id": "INC-DEAD",
        "expires_at": expired_ts,
    }
    idem_key = "strandops-order-backlog:ALARM:2026-12-19T12:00"
    table.items[(f"IDEMPOTENCY#{idem_key}", "DEDUPE")] = {
        "incident_id": f"IDEMPOTENCY#{idem_key}",
        "item_type": "DEDUPE",
        "linked_incident_id": "INC-DEAD",
        "status": "IN_PROGRESS",
        "expires_at": future_ts,
    }

    fake_provider = MagicMock()
    fake_provider.live_telemetry_snapshot.return_value = {
        "data_quality": "fresh",
        "ecs": {
            "status": "ok",
            "desired_count": 2,
            "running_count": 2,
            "deployment_in_progress": False,
            "all_running_tasks_match_active": True,
            "matches_known_good": True,
        },
        "metrics": {"error_rate_pct": 0.0},
        "sqs": {"dlq_count": 0},
    }
    monkeypatch.setattr("strandops.runtime.incident_worker.get_cloud_provider", lambda: fake_provider)

    def _resolving_agent(_prompt: str):
        safety_policy.record_verification_result({
            "source": "aws-live",
            "all_recovered": True,
            "stability": "STABLE",
            "verification_checkpoints": 3,
            "checkpoints_passed": 3,
            "checkpoints_failed": 0,
            "distinct_metric_observations": 2,
            "queue_draining": True,
            "canary_verification": {"executed": True, "passed": True, "order_id": "CANARY-CRASH"},
            "orders_reconciliation": {"reconciled": True, "pending": 0, "failed": 0},
            "dlq_unrecovered_count": 0,
        })
        return "Recovered dead worker incident."

    sqs = MagicMock()
    worker = IncidentWorker(
        incidents_queue_url="https://sqs/incidents",
        store=_make_store_with_table(table),
        sqs_client=sqs,
        agent_factory=lambda: _resolving_agent,
    )
    out = worker.handle_message({"ReceiptHandle": "rh-recover", "Body": _alarm_body()})
    assert out["status"] == "RESOLVED"
    sqs.delete_message.assert_called_once()


def test_exception_crash_releases_incomplete_idempotency_for_redelivery():
    table = _InMemoryIncidentTable()
    store = _make_store_with_table(table)
    sqs = MagicMock()

    def _boom(_prompt: str):
        raise RuntimeError("Transient runtime error")

    worker = IncidentWorker(
        incidents_queue_url="https://sqs/incidents",
        store=store,
        sqs_client=sqs,
        agent_factory=lambda: _boom,
    )
    res = worker.handle_message({"ReceiptHandle": "rh-boom", "Body": _alarm_body()})
    assert res["status"] == "error"
    sqs.delete_message.assert_not_called()
    idem_key = "strandops-order-backlog:ALARM:2026-12-19T12:00"
    assert (f"IDEMPOTENCY#{idem_key}", "DEDUPE") not in table.items
    assert (IncidentStore.LOCK_PK, IncidentStore.LOCK_SK) not in table.items


def test_api_handler_excessive_request_and_pagination_guards():
    # Reject oversized path
    long_path = lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/" + "a" * 300})
    assert long_path["statusCode"] == 400

    # Reject GET with body
    get_body = lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/health", "body": "{}"})
    assert get_body["statusCode"] == 400

    # Reject excessive query params
    many_qs = {f"k{i}": "v" for i in range(10)}
    qs_resp = lambda_handler({"requestContext": {"http": {"method": "GET"}}, "rawPath": "/incidents", "queryStringParameters": many_qs})
    assert qs_resp["statusCode"] == 400

    # Bound DynamoDB query pagination to max_pages
    table = MagicMock()
    table.query.return_value = {"Items": [{"order_id": "O1"}], "LastEvaluatedKey": {"order_id": "O1"}}
    cnt, items = ReadOnlyDashboardService._paginate_query(table, max_pages=3)
    assert table.query.call_count == 3
    assert cnt == 3 and len(items) == 3
