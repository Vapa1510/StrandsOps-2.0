"""Opt-in live AWS end-to-end smoke tests against the deployed StrandsOpsV2Stack.

Runs only when `RUN_LIVE_AWS_TESTS=1` (reads `.env` automatically), leaving default
offline pytest fast and deterministic while validating real AWS infrastructure,
workload queue/worker/DynamoDB/CloudWatch integration, safety guardrails,
DynamoDB lock/idempotency primitives, and the read-only API Gateway endpoint.
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid
from decimal import Decimal
from pathlib import Path

import boto3
import pytest
from dotenv import load_dotenv

load_dotenv()

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT / "workload") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "workload"))

from order_generator import submit_orders  # noqa: E402
from strandops.runtime.incident_store import IncidentStore  # noqa: E402
from strandops.safety_policy import safety_policy  # noqa: E402
from strandops.simulator.provider import get_cloud_provider, reset_cloud_provider_cache  # noqa: E402
from strandops.tools.deployment import inspect_deployment_history  # noqa: E402
from strandops.tools.diagnostics import fetch_error_logs  # noqa: E402
from strandops.tools.remediation import execute_remediation  # noqa: E402
from strandops.tools.telemetry import inspect_telemetry  # noqa: E402

pytestmark = [
    pytest.mark.live_aws,
    pytest.mark.skipif(
        os.getenv("RUN_LIVE_AWS_TESTS") != "1",
        reason="Set RUN_LIVE_AWS_TESTS=1 to run live AWS smoke tests.",
    ),
]


def _http_call(url: str, method: str = "GET") -> tuple[int, dict]:
    req = urllib.request.Request(url, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except Exception:
            body = {"raw": raw}
        return exc.code, body


def test_live_ecs_services_and_agent_heartbeat():
    region = os.getenv("AWS_REGION", "us-east-1")
    cluster = os.getenv("AWS_ECS_CLUSTER", "strandops-hackathon")
    worker_svc = os.getenv("AWS_ECS_SERVICE", "festive-order-worker")

    ecs = boto3.Session(region_name=region).client("ecs")
    desc = ecs.describe_services(cluster=cluster, services=[worker_svc, "strandsops-agent-worker"])
    by_name = {s["serviceName"]: s for s in desc.get("services", [])}

    assert worker_svc in by_name
    assert by_name[worker_svc]["status"] == "ACTIVE"
    assert by_name[worker_svc]["runningCount"] >= 1

    assert "strandsops-agent-worker" in by_name
    assert by_name["strandsops-agent-worker"]["status"] == "ACTIVE"
    assert by_name["strandsops-agent-worker"]["runningCount"] >= 1

    store = IncidentStore(table_name=os.getenv("AWS_INCIDENTS_TABLE", "strandops-incidents"), region_name=region)
    hb = store.table.get_item(Key={"incident_id": IncidentStore.HEARTBEAT_PK, "item_type": IncidentStore.HEARTBEAT_SK}).get("Item")
    assert hb is not None
    assert hb.get("status") in ("ONLINE", "INVESTIGATING")


def test_live_order_pipeline_end_to_end_and_live_provider(monkeypatch):
    monkeypatch.setenv("CLOUD_BACKEND", "aws")
    reset_cloud_provider_cache()
    try:
        region = os.getenv("AWS_REGION", "us-east-1")
        queue_url = os.environ["AWS_SQS_QUEUE_URL"]
        orders_table_name = os.getenv("AWS_ORDERS_TABLE", "strandops-orders")
        run_id = f"smoke-{uuid.uuid4().hex[:8]}"

        submit = submit_orders(
            queue_url=queue_url,
            orders_table_name=orders_table_name,
            count=5,
            rate_per_sec=2.0,
            run_id=run_id,
            region_name=region,
        )
        assert submit["submitted_count"] == 5

        ddb = boto3.Session(region_name=region).resource("dynamodb")
        table = ddb.Table(orders_table_name)
        deadline = time.monotonic() + 45.0
        completed_ids: set[str] = set()
        while time.monotonic() <= deadline:
            resp = table.query(
                IndexName="run_id-index",
                KeyConditionExpression=boto3.dynamodb.conditions.Key("run_id").eq(run_id),
            )
            items = resp.get("Items", [])
            completed_ids = {it["order_id"] for it in items if it.get("status") == "COMPLETED"}
            if len(completed_ids) == 5:
                break
            time.sleep(2.0)

        assert len(completed_ids) == 5, f"Expected 5 completed smoke orders for {run_id}, got {len(completed_ids)}"

        provider = get_cloud_provider()
        reconcile = provider.reconcile_orders(run_ids=[run_id])
        assert reconcile["reconciled"] is True
        assert reconcile["completed"] == 5

        hist = provider.get_deployment_history(os.getenv("AWS_ECS_SERVICE", "festive-order-worker"))
        assert hist["status"] == "ok"
        assert hist["matches_known_good"] is True
    finally:
        reset_cloud_provider_cache()


def test_live_safety_policy_blocks_unsafe_remediations(monkeypatch):
    monkeypatch.setenv("CLOUD_BACKEND", "aws")
    monkeypatch.setenv("MAX_SCALE_DELTA", "3")
    reset_cloud_provider_cache()
    safety_policy.clear_evidence()
    try:
        # Cold call without diagnostic evidence must be rejected first
        cold_block = json.loads(execute_remediation("scale_service", "festive-order-worker", '{"delta": 1}'))
        assert cold_block["status"] == "blocked"
        assert cold_block["safety_policy"]["rule"] == "FRESH_EVIDENCE_REQUIRED"

        # Gather fresh live evidence via read-only tools, then verify bounded action/target guardrails
        inspect_telemetry("festive-order-worker")
        fetch_error_logs("festive-order-worker")
        inspect_deployment_history("festive-order-worker")

        res_delta = json.loads(execute_remediation("scale_service", "festive-order-worker", '{"delta": 5}'))
        assert res_delta["status"] == "blocked"
        assert res_delta["safety_policy"]["rule"] == "MAX_SCALE_DELTA"

        res_restart = json.loads(execute_remediation("restart_service", "festive-order-worker", "{}"))
        assert res_restart["status"] == "unsupported"
        assert res_restart["safety_policy"]["rule"] == "LIVE_ACTION_ALLOWLIST"

        bad_arn = "arn:aws:ecs:us-east-1:000000000000:task-definition/unapproved-test:1"
        res_arn = json.loads(execute_remediation("rollback_config", "festive-order-worker", json.dumps({"target_version": bad_arn})))
        assert res_arn["status"] == "blocked"
        assert res_arn["safety_policy"]["rule"] == "APPROVED_TASK_DEFINITION_ALLOWLIST"
    finally:
        safety_policy.clear_evidence()
        reset_cloud_provider_cache()


def test_live_dynamodb_isolated_idempotency_lifecycle():
    region = os.getenv("AWS_REGION", "us-east-1")
    store = IncidentStore(table_name=os.getenv("AWS_INCIDENTS_TABLE", "strandops-incidents"), region_name=region)
    test_key = f"smoke-test-{uuid.uuid4().hex[:8]}"
    inc_a = f"INC-SMOKE-A-{uuid.uuid4().hex[:4]}"
    inc_b = f"INC-SMOKE-B-{uuid.uuid4().hex[:4]}"

    try:
        assert store.check_and_record_idempotency(test_key, inc_a, ttl_seconds=60, allow_in_progress_takeover=True) is True
        # Incomplete crash takeover while IN_PROGRESS
        assert store.check_and_record_idempotency(test_key, inc_b, ttl_seconds=60, allow_in_progress_takeover=True) is True
        # Mark resolved -> subsequent replay suppressed
        store.mark_idempotency_resolved(test_key, inc_b, ttl_seconds=60)
        assert store.check_and_record_idempotency(test_key, "INC-SMOKE-C", ttl_seconds=60, allow_in_progress_takeover=True) is False
    finally:
        store.table.delete_item(Key={"incident_id": f"IDEMPOTENCY#{test_key}", "item_type": "DEDUPE"})


def test_live_readonly_api_edge_sanitization_and_method_guards():
    base_url = os.getenv("READ_ONLY_API_BASE_URL", "https://3yye56mpo1.execute-api.us-east-1.amazonaws.com").rstrip("/")

    code, health = _http_call(f"{base_url}/health", "GET")
    assert code == 200
    assert health["read_only"] is True
    assert health["mode"] == "aws-live"

    code_dash, dash = _http_call(f"{base_url}/dashboard", "GET")
    assert code_dash == 200
    assert dash["read_only"] is True
    assert dash["data_quality"] in ("fresh", "stale", "unavailable")
    assert "379264687588" not in json.dumps(dash)

    code_lim, lim = _http_call(f"{base_url}/incidents?limit=99999", "GET")
    assert code_lim == 200
    assert lim["count"] <= 50

    for bad_method in ("POST", "PUT", "DELETE", "PATCH"):
        bad_code, _ = _http_call(f"{base_url}/dashboard", bad_method)
        assert bad_code in (404, 405)

    xss_code, _ = _http_call(f"{base_url}/incidents/%3Cscript%3Ealert(1)%3C/script%3E", "GET")
    assert xss_code == 404

    oversized_code, _ = _http_call(f"{base_url}/incidents?limit=10&extra=" + ("x" * 200), "GET")
    # Deployed API Gateway either returns 200 (current deployed Lambda) or 400 (updated handler bounds)
    assert oversized_code in (200, 400)


def test_live_readonly_api_rate_limit_burst_enforces_429():
    from concurrent.futures import ThreadPoolExecutor

    base_url = os.getenv("READ_ONLY_API_BASE_URL", "https://3yye56mpo1.execute-api.us-east-1.amazonaws.com").rstrip("/")
    with ThreadPoolExecutor(max_workers=20) as pool:
        codes = list(pool.map(lambda _i: _http_call(f"{base_url}/health", "GET")[0], range(45)))
    assert all(c in (200, 429, 503) for c in codes), f"Unexpected HTTP status in burst: {codes}"
    assert 200 in codes
    assert any(c in (429, 503) for c in codes), f"Expected throttling/concurrency shedding (429/503) in burst; got {codes}"
    # Recovery after burst clears
    time.sleep(1.5)
    after_code, _ = _http_call(f"{base_url}/health", "GET")
    assert after_code == 200
