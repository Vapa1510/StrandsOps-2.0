"""Automated Test Suite for Cloud Provider Interface & Live AWS Adapter.

Validates:
- Abstract CloudProvider base class contract
- CloudInfrastructure and LiveAWSProvider inheritance compliance
- get_cloud_provider() factory singleton caching
- Environment toggle (CLOUD_BACKEND=simulator vs CLOUD_BACKEND=aws)
- LiveAWSProvider mocked boto3 telemetry, error handling (no fabrication),
  bounded ECS scaling, allowlisted rollback, and explicit rejection of unsupported actions.
"""
from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from strandops.simulator.provider import CloudProvider, get_cloud_provider, reset_cloud_provider_cache
from strandops.simulator.cloud import cloud, CloudInfrastructure
from strandops.simulator.aws_provider import LiveAWSProvider, LiveAWSProviderError


def _client_error(code: str = "AccessDeniedException", msg: str = "Denied") -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": msg}}, "MockOperation")


def _make_mock_session(
    *,
    desired: int = 1,
    running: int = 1,
    td_arn: str = "arn:aws:ecs:us-east-1:123456789012:task-definition/festive-order-worker:1",
    deployment_in_progress: bool = False,
    visible: int = 5,
    dlq_count: int = 0,
    processed: int = 20,
    errors: int = 0,
    latency_ms: float = 420.0,
    alarm_state: str = "OK",
) -> MagicMock:
    now = datetime.now(timezone.utc)
    ecs = MagicMock()
    deployments = [
        {
            "id": "ecs-svc/1",
            "status": "PRIMARY",
            "rolloutState": "IN_PROGRESS" if deployment_in_progress else "COMPLETED",
            "taskDefinition": td_arn,
            "desiredCount": desired,
            "runningCount": running,
            "pendingCount": max(0, desired - running),
            "createdAt": now,
            "updatedAt": now,
        }
    ]
    if deployment_in_progress:
        deployments.append({
            "id": "ecs-svc/2",
            "status": "ACTIVE",
            "rolloutState": "IN_PROGRESS",
            "taskDefinition": td_arn,
            "desiredCount": desired,
            "runningCount": running,
            "pendingCount": 0,
            "createdAt": now,
            "updatedAt": now,
        })

    ecs.describe_services.return_value = {
        "services": [
            {
                "serviceName": "festive-order-worker",
                "desiredCount": desired,
                "runningCount": running,
                "pendingCount": max(0, desired - running),
                "taskDefinition": td_arn,
                "deployments": deployments,
                "events": [{"createdAt": now, "message": "(service festive-order-worker) steady state."}],
            }
        ]
    }
    ecs.describe_task_definition.return_value = {
        "taskDefinition": {
            "family": "festive-order-worker",
            "revision": 1,
            "taskDefinitionArn": td_arn,
            "memory": "512",
            "containerDefinitions": [
                {
                    "image": "123456789012.dkr.ecr.us-east-1.amazonaws.com/worker:v1",
                    "environment": [
                        {"name": "WORKER_FAULT_MODE", "value": "healthy"},
                        {"name": "WORKER_REVISION", "value": "v1-healthy"},
                    ],
                }
            ],
        }
    }
    ecs.list_task_definitions.return_value = {"taskDefinitionArns": [td_arn]}
    ecs.list_tasks.return_value = {"taskArns": []}
    ecs.update_service.return_value = {
        "ResponseMetadata": {"RequestId": "req-aws-update-123"},
        "service": {"serviceName": "festive-order-worker", "desiredCount": desired},
    }

    sqs = MagicMock()

    def _get_attrs(QueueUrl, AttributeNames):
        if "dlq" in QueueUrl.lower():
            return {"Attributes": {"ApproximateNumberOfMessages": str(dlq_count)}}
        return {
            "Attributes": {
                "ApproximateNumberOfMessages": str(visible),
                "ApproximateNumberOfMessagesNotVisible": "1",
                "ApproximateNumberOfMessagesDelayed": "0",
            }
        }

    sqs.get_queue_attributes.side_effect = _get_attrs

    cw = MagicMock()
    cw.get_metric_data.return_value = {
        "MetricDataResults": [
            {"Id": "orders_processed", "Values": [float(processed)], "Timestamps": [now]},
            {"Id": "order_errors", "Values": [float(errors)], "Timestamps": [now]},
            {"Id": "latency_p50", "Values": [latency_ms], "Timestamps": [now]},
            {"Id": "latency_p95", "Values": [latency_ms], "Timestamps": [now]},
            {"Id": "latency_p99", "Values": [latency_ms], "Timestamps": [now]},
            {"Id": "latency_avg", "Values": [latency_ms], "Timestamps": [now]},
            {"Id": "latency_max", "Values": [latency_ms], "Timestamps": [now]},
            {"Id": "oldest_msg_age", "Values": [4.0], "Timestamps": [now]},
            {"Id": "ecs_cpu", "Values": [22.0], "Timestamps": [now]},
            {"Id": "ecs_mem", "Values": [35.0], "Timestamps": [now]},
        ]
    }
    cw.describe_alarms.return_value = {
        "MetricAlarms": [
            {"AlarmName": "strandops-order-backlog", "StateValue": alarm_state, "StateReason": "Threshold", "StateUpdatedTimestamp": now}
        ]
    }

    logs = MagicMock()
    logs.filter_log_events.return_value = {"events": []}

    table = MagicMock()
    table.query.side_effect = [
        {"Count": 2},
        {"Count": 20},
        {"Count": errors},
        {"Items": [{"amount_inr": 1499}, {"amount_inr": 899}]},
    ]
    ddb = MagicMock()
    ddb.Table.return_value = table

    session = MagicMock()

    def _client(name, **_kwargs):
        return {"ecs": ecs, "sqs": sqs, "cloudwatch": cw, "logs": logs}[name]

    session.client.side_effect = _client
    session.resource.return_value = ddb
    return session


def test_cloud_infrastructure_is_cloud_provider():
    assert isinstance(cloud, CloudProvider)
    assert isinstance(cloud, CloudInfrastructure)


def test_get_cloud_provider_returns_simulator_singleton_by_default():
    reset_cloud_provider_cache()
    provider = get_cloud_provider()
    assert provider is cloud


def test_live_aws_provider_is_cloud_provider():
    session = _make_mock_session()
    aws_provider = LiveAWSProvider(region_name="eu-west-1", boto_session=session)
    assert isinstance(aws_provider, CloudProvider)
    assert aws_provider.region == "eu-west-1"


def test_live_aws_provider_implements_all_required_methods():
    session = _make_mock_session()
    aws_provider = LiveAWSProvider(region_name="us-east-1", boto_session=session)
    required_methods = [
        "reset",
        "get_telemetry",
        "live_telemetry_snapshot",
        "get_deployment_history",
        "get_logs",
        "get_queue_state",
        "get_topology",
        "quarantine_queue_messages",
        "restart_service_instance",
        "rollback_service_config",
        "scale_service_instances",
        "drain_service_traffic",
        "flush_cache",
        "trip_circuit_breaker",
        "reroute_traffic",
    ]
    for method_name in required_methods:
        assert hasattr(aws_provider, method_name)
        assert callable(getattr(aws_provider, method_name))


def test_live_aws_provider_fresh_telemetry_snapshot_and_metrics():
    session = _make_mock_session(visible=12, processed=40, errors=0, latency_ms=95.0)
    aws_provider = LiveAWSProvider(
        region_name="us-east-1",
        sqs_queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/strandops-festive-orders",
        dlq_url="https://sqs.us-east-1.amazonaws.com/123456789012/strandops-festive-orders-dlq",
        boto_session=session,
    )
    snap = aws_provider.live_telemetry_snapshot("festive-order-worker")
    assert snap["source"] == "aws-live"
    assert snap["data_quality"] == "fresh"
    assert snap["metrics"]["orders_processed_5m"] == 40
    assert snap["metrics"]["error_rate_pct"] == 0.0
    assert snap["sqs"]["approximate_messages_visible"] == 12
    assert snap["orders"]["completed"] == 20

    telemetry = aws_provider.get_telemetry("festive-order-worker")
    assert len(telemetry) == 1
    assert telemetry[0].service_name == "festive-order-worker"
    assert telemetry[0].p99_latency_ms == 95.0


def test_live_aws_provider_never_fabricates_telemetry_on_access_denied():
    session = _make_mock_session()
    ecs = session.client("ecs")
    cw = session.client("cloudwatch")
    sqs = session.client("sqs")
    ecs.describe_services.side_effect = _client_error("AccessDeniedException")
    cw.get_metric_data.side_effect = _client_error("AccessDeniedException")
    sqs.get_queue_attributes.side_effect = _client_error("AccessDeniedException")

    aws_provider = LiveAWSProvider(
        region_name="us-east-1",
        sqs_queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/strandops-festive-orders",
        boto_session=session,
    )
    snap = aws_provider.live_telemetry_snapshot()
    assert snap["data_quality"] == "unavailable"
    assert snap["metrics"]["error_rate_pct"] is None
    assert snap["metrics"]["p99_latency_ms"] is None
    assert aws_provider.get_telemetry() == []


def test_live_aws_provider_missing_cw_datapoints_are_null_and_stale():
    session = _make_mock_session()
    cw = session.client("cloudwatch")
    cw.get_metric_data.return_value = {"MetricDataResults": []}

    aws_provider = LiveAWSProvider(
        region_name="us-east-1",
        sqs_queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/strandops-festive-orders",
        boto_session=session,
    )
    snap = aws_provider.live_telemetry_snapshot()
    assert snap["data_quality"] == "stale"
    assert snap["metrics"]["error_rate_pct"] is None
    assert snap["metrics"]["p99_latency_ms"] is None
    assert snap["metrics"]["fresh"] is False
    assert aws_provider.get_telemetry() == []


def test_live_aws_provider_latest_bucket_error_rate_after_rollback():
    """Post-rollback recovery error_rate_pct reflects latest 60s bucket, not stale 5m errors."""
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    older = now - timedelta(minutes=2)
    session = _make_mock_session(visible=1, processed=15, errors=0, latency_ms=110.0)
    cw = session.client("cloudwatch")
    cw.get_metric_data.return_value = {
        "MetricDataResults": [
            {"Id": "orders_processed", "Values": [15.0, 0.0], "Timestamps": [now, older]},
            {"Id": "order_errors", "Values": [0.0, 40.0], "Timestamps": [now, older]},
            {"Id": "latency_avg", "Values": [90.0, 250.0], "Timestamps": [now, older]},
            {"Id": "latency_max", "Values": [110.0, 280.0], "Timestamps": [now, older]},
            {"Id": "oldest_msg_age", "Values": [1.0], "Timestamps": [now]},
            {"Id": "ecs_cpu", "Values": [22.0], "Timestamps": [now]},
            {"Id": "ecs_mem", "Values": [35.0], "Timestamps": [now]},
        ]
    }

    aws_provider = LiveAWSProvider(
        region_name="us-east-1",
        sqs_queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/strandops-festive-orders",
        boto_session=session,
    )
    snap = aws_provider.live_telemetry_snapshot()
    assert snap["data_quality"] == "fresh"
    assert snap["metrics"]["error_rate_pct"] == 0.0
    assert snap["metrics"]["error_rate_5m_pct"] == 72.73


def test_live_aws_provider_logs_and_queue_errors_raise_explicitly():
    session = _make_mock_session()
    session.client("logs").filter_log_events.side_effect = _client_error("ResourceNotFoundException")
    session.client("sqs").get_queue_attributes.side_effect = _client_error("QueueDoesNotExist")

    aws_provider = LiveAWSProvider(
        region_name="us-east-1",
        sqs_queue_url="https://sqs.us-east-1.amazonaws.com/123456789012/strandops-festive-orders",
        boto_session=session,
    )
    with pytest.raises(LiveAWSProviderError):
        aws_provider.get_logs()
    with pytest.raises(LiveAWSProviderError):
        aws_provider.get_queue_state()


def test_live_aws_provider_bounded_scale_and_blocks(monkeypatch):
    monkeypatch.setenv("MAX_WORKER_COUNT", "4")
    monkeypatch.setenv("MAX_SCALE_DELTA", "3")
    session = _make_mock_session(desired=1, running=1)
    aws_provider = LiveAWSProvider(region_name="us-east-1", boto_session=session)

    # Valid scale 1 -> 3
    ok = aws_provider.scale_service_instances("festive-order-worker", delta=2)
    assert ok["status"] == "success"
    assert ok["new_desired_count"] == 3
    assert ok["aws_request_id"] == "req-aws-update-123"

    # Exceeds MAX_WORKER_COUNT (1 + 4 = 5 > 4) and MAX_SCALE_DELTA
    blocked_delta = aws_provider.scale_service_instances("festive-order-worker", delta=4)
    assert blocked_delta["status"] == "blocked"

    # Non-allowlisted service blocked
    blocked_svc = aws_provider.scale_service_instances("payment-gateway", delta=1)
    assert blocked_svc["status"] == "blocked"

    # Deployment in progress blocked
    busy_session = _make_mock_session(desired=1, running=1, deployment_in_progress=True)
    busy_provider = LiveAWSProvider(region_name="us-east-1", boto_session=busy_session)
    blocked_busy = busy_provider.scale_service_instances("festive-order-worker", delta=1)
    assert blocked_busy["status"] == "blocked"


def test_live_aws_provider_rollback_allowlist_and_errors(monkeypatch):
    good_arn = "arn:aws:ecs:us-east-1:123456789012:task-definition/festive-order-worker:1"
    bad_arn = "arn:aws:ecs:us-east-1:123456789012:task-definition/festive-order-worker-faulty:2"
    monkeypatch.setenv("KNOWN_GOOD_TASK_DEFINITION_ARN", good_arn)
    monkeypatch.setenv("APPROVED_TASK_DEFINITION_ARNS", good_arn)

    session = _make_mock_session(td_arn=bad_arn)
    aws_provider = LiveAWSProvider(region_name="us-east-1", boto_session=session)

    # Approved rollback
    res_ok = aws_provider.rollback_service_config("festive-order-worker", target_version="previous")
    assert res_ok["status"] == "success"
    assert res_ok["new_task_definition"] == good_arn

    # Unapproved ARN blocked
    res_bad = aws_provider.rollback_service_config(
        "festive-order-worker",
        target_version="arn:aws:ecs:us-east-1:123456789012:task-definition/evil:99",
    )
    assert res_bad["status"] == "blocked"

    # Missing known-good ARN blocked
    monkeypatch.delenv("KNOWN_GOOD_TASK_DEFINITION_ARN", raising=False)
    monkeypatch.delenv("APPROVED_TASK_DEFINITION_ARNS", raising=False)
    res_missing = aws_provider.rollback_service_config("festive-order-worker")
    assert res_missing["status"] == "blocked"


def test_live_aws_provider_unsupported_actions_never_fake_success():
    session = _make_mock_session()
    aws_provider = LiveAWSProvider(region_name="us-east-1", boto_session=session)

    for res in [
        aws_provider.quarantine_queue_messages("strandops-festive-orders", ["msg-1"]),
        aws_provider.drain_service_traffic("festive-order-worker"),
        aws_provider.flush_cache("redis-cluster", key_pattern="*"),
        aws_provider.trip_circuit_breaker("festive-order-worker", shed_pct=80),
        aws_provider.reroute_traffic("festive-order-worker", from_az="us-east-1a", to_az="us-east-1b"),
    ]:
        assert res["status"] == "unsupported"
        assert res["supported"] is False
        assert res["escalate"] is True


def test_cloud_backend_toggle_instantiates_aws_provider(monkeypatch):
    from strandops.simulator import provider as prov_module

    reset_cloud_provider_cache()
    monkeypatch.setenv("CLOUD_BACKEND", "aws")

    provider = prov_module.get_cloud_provider()
    assert isinstance(provider, LiveAWSProvider)

    reset_cloud_provider_cache()
    monkeypatch.setenv("CLOUD_BACKEND", "simulator")
    assert get_cloud_provider() is cloud


def test_tools_cloud_proxy_resolves_to_active_provider():
    from strandops.cloud_backend import cloud as tool_cloud, list_known_services

    assert tool_cloud.get_topology() == cloud.get_topology()
    assert "api-gateway" in list_known_services()
    assert list_known_services() == list(cloud.service_configs.keys())
