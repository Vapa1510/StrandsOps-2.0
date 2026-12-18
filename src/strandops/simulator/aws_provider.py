"""Live AWS Cloud Provider for StrandsOps 2.0.

Implements CloudProvider using real AWS APIs via boto3:
- Observability: Amazon CloudWatch Metrics, CloudWatch Logs, CloudWatch Alarms
- Queueing: Amazon SQS & Dead-Letter Queues (DLQ)
- Orchestration: Amazon ECS (Fargate) service & deployment inspection + bounded UpdateService
- Business Verification: DynamoDB order state reconciliation (strandops-orders)

Rules enforced here:
- Never fabricate AWS telemetry or success responses when APIs fail or are unconfigured.
- Never silently fall back to the local simulator.
- Resolve credentials through standard boto3 session chain (IAM role, SSO, STS, env).
- Enforce allowlisted cluster/service, worker count caps, and approved rollback ARNs.
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional

import boto3
from boto3.dynamodb.conditions import Key
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from strandops.simulator.models import (
    ChaosScenario,
    IncidentRecord,
    LogSeverity,
    MetricSnapshot,
    QueueState,
    ServiceHealth,
    StructuredLog,
)
from strandops.simulator.provider import CloudProvider
from strandops.sla import is_sla_breached


class LiveAWSProviderError(RuntimeError):
    """Raised when a live AWS telemetry or queue inspection call fails."""


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _queue_name_from_url(url: str, fallback: str) -> str:
    if not url:
        return fallback
    parts = url.rstrip("/").split("/")
    return parts[-1] if parts and parts[-1] else fallback


def _to_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    if isinstance(val, Decimal):
        return float(val)
    return float(val)


class LiveAWSProvider(CloudProvider):
    """Production CloudProvider adapter communicating directly with AWS APIs."""

    def __init__(
        self,
        region_name: Optional[str] = None,
        ecs_cluster: Optional[str] = None,
        ecs_service: Optional[str] = None,
        sqs_queue_url: Optional[str] = None,
        dlq_url: Optional[str] = None,
        log_group_name: Optional[str] = None,
        orders_table_name: Optional[str] = None,
        alarm_name: Optional[str] = None,
        boto_session: Any = None,
    ) -> None:
        env_region = os.getenv("AWS_REGION") or "us-east-1"
        self.region = (region_name or "").strip() or env_region
        self.ecs_cluster = (
            ecs_cluster
            or os.getenv("STRANDSOPS_ALLOWED_CLUSTER")
            or os.getenv("AWS_ECS_CLUSTER")
            or "strandops-hackathon"
        )
        self.ecs_service = (
            ecs_service
            or os.getenv("STRANDSOPS_ALLOWED_SERVICE")
            or os.getenv("AWS_ECS_SERVICE")
            or "festive-order-worker"
        )
        self.sqs_queue_url = sqs_queue_url if sqs_queue_url is not None else os.getenv("AWS_SQS_QUEUE_URL", "")
        self.dlq_url = dlq_url if dlq_url is not None else os.getenv("AWS_SQS_DLQ_URL", "")
        self.log_group_name = log_group_name or os.getenv("AWS_CLOUDWATCH_LOG_GROUP", "/strandops/order-worker")
        self.orders_table_name = orders_table_name or os.getenv("AWS_ORDERS_TABLE", "strandops-orders")
        self.alarm_name = alarm_name or os.getenv("AWS_ALARM_NAME", "strandops-order-backlog")
        self.error_alarm_name = os.getenv("AWS_ERROR_ALARM_NAME", "strandops-order-errors")

        self.session = boto_session or self._build_session(self.region)
        client_cfg = Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 2})

        self.cw = self.session.client("cloudwatch", config=client_cfg)
        self.logs_client = self.session.client("logs", config=client_cfg)
        self.sqs = self.session.client("sqs", config=client_cfg)
        self.ecs = self.session.client("ecs", config=client_cfg)
        self.ddb = self.session.resource("dynamodb", config=client_cfg)

        self.active_incident: Optional[IncidentRecord] = None
        self.active_chaos: Optional[ChaosScenario] = None
        self.last_telemetry_error: Optional[str] = None
        self.last_logs_error: Optional[str] = None
        self.last_queue_error: Optional[str] = None

        self.known_services = [self.ecs_service]
        self.dependencies = {
            self.ecs_service: [
                _queue_name_from_url(self.sqs_queue_url, "strandops-festive-orders"),
                self.orders_table_name,
            ]
        }

    @staticmethod
    def _build_session(region: str):
        access_key = os.getenv("AWS_ACCESS_KEY_ID")
        secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
        session_token = os.getenv("AWS_SESSION_TOKEN")
        profile_name = os.getenv("AWS_PROFILE")
        if access_key and secret_key:
            return boto3.Session(
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
                aws_session_token=session_token,
                region_name=region,
            )
        if profile_name:
            return boto3.Session(profile_name=profile_name, region_name=region)
        return boto3.Session(region_name=region)

    def reset(self) -> None:
        self.active_incident = None
        self.active_chaos = None
        self.last_telemetry_error = None
        self.last_logs_error = None
        self.last_queue_error = None

    def _allowed_services(self) -> List[str]:
        raw = os.getenv("STRANDSOPS_ALLOWED_SERVICES", "")
        if raw.strip():
            return [s.strip() for s in raw.split(",") if s.strip()]
        return [self.ecs_service]

    def _is_allowlisted_service(self, service_name: str) -> bool:
        normalized = service_name.strip().lower().replace(" ", "-").replace("_", "-")
        allowed = [s.lower() for s in self._allowed_services()]
        return normalized in allowed

    def _max_worker_count(self) -> int:
        return int(os.getenv("MAX_WORKER_COUNT", "4"))

    def _min_worker_count(self) -> int:
        return int(os.getenv("MIN_WORKER_COUNT", "1"))

    def _max_scale_delta(self) -> int:
        return int(os.getenv("MAX_SCALE_DELTA", "3"))

    def _approved_task_definitions(self) -> List[str]:
        arns: List[str] = []
        known_good = os.getenv("KNOWN_GOOD_TASK_DEFINITION_ARN", "").strip()
        if known_good:
            arns.append(known_good)
        extra = os.getenv("APPROVED_TASK_DEFINITION_ARNS", "")
        for item in extra.split(","):
            item = item.strip()
            if item and item not in arns:
                arns.append(item)
        return arns

    # ── ECS Deployment & Task Inspection ─────────────────────────────────

    def get_deployment_history(self, service_name: Optional[str] = None) -> Dict[str, Any]:
        """Inspect real ECS service state, task definition environment, deployments, and stopped tasks."""
        target = (service_name or self.ecs_service).strip()
        if not self._is_allowlisted_service(target):
            return {
                "status": "error",
                "cluster": self.ecs_cluster,
                "service": target,
                "error": f"Service '{target}' is not in allowlisted sandbox services: {self._allowed_services()}",
            }

        try:
            desc = self.ecs.describe_services(cluster=self.ecs_cluster, services=[target])
        except (ClientError, BotoCoreError, Exception) as exc:
            return {
                "status": "unavailable",
                "cluster": self.ecs_cluster,
                "service": target,
                "error": f"ECS describe_services failed: {type(exc).__name__}: {exc}",
            }

        services = desc.get("services", [])
        if not services:
            failures = desc.get("failures", [])
            return {
                "status": "unavailable",
                "cluster": self.ecs_cluster,
                "service": target,
                "error": f"ECS service '{target}' not found in cluster '{self.ecs_cluster}' (failures={failures})",
            }

        svc = services[0]
        active_td_arn = svc.get("taskDefinition", "")
        deployments = [
            {
                "id": d.get("id"),
                "status": d.get("status"),
                "rollout_state": d.get("rolloutState"),
                "rollout_state_reason": d.get("rolloutStateReason"),
                "task_definition": d.get("taskDefinition"),
                "desired_count": d.get("desiredCount"),
                "running_count": d.get("runningCount"),
                "pending_count": d.get("pendingCount"),
                "created_at": d["createdAt"].isoformat() if isinstance(d.get("createdAt"), datetime) else str(d.get("createdAt", "")),
                "updated_at": d["updatedAt"].isoformat() if isinstance(d.get("updatedAt"), datetime) else str(d.get("updatedAt", "")),
            }
            for d in svc.get("deployments", [])
        ]
        deployment_in_progress = (
            len(deployments) > 1
            or any(d.get("rollout_state") == "IN_PROGRESS" for d in deployments)
        )

        td_details: Dict[str, Any] = {}
        recent_revisions: List[str] = []
        if active_td_arn:
            try:
                td_resp = self.ecs.describe_task_definition(taskDefinition=active_td_arn)
                td = td_resp.get("taskDefinition", {})
                containers = td.get("containerDefinitions", [])
                env_map: Dict[str, str] = {}
                if containers:
                    for item in containers[0].get("environment", []):
                        name = item.get("name", "")
                        if name in ("WORKER_FAULT_MODE", "WORKER_REVISION", "WORKER_PROCESS_DELAY_MS"):
                            env_map[name] = item.get("value", "")
                raw_mem = td.get("memory") or (containers[0].get("memory") if containers else None)
                try:
                    memory_mib = float(raw_mem) if raw_mem is not None else None
                except (TypeError, ValueError):
                    memory_mib = None
                td_details = {
                    "family": td.get("family"),
                    "revision": td.get("revision"),
                    "task_definition_arn": td.get("taskDefinitionArn", active_td_arn),
                    "image": containers[0].get("image") if containers else None,
                    "memory_mib": memory_mib,
                    "env_flags": env_map,
                }
                family = td.get("family")
                if family:
                    ltd = self.ecs.list_task_definitions(familyPrefix=family, sort="DESC", maxResults=5)
                    recent_revisions = ltd.get("taskDefinitionArns", [])
            except Exception as exc:
                td_details = {"task_definition_arn": active_td_arn, "error": f"{type(exc).__name__}: {exc}"}

        all_running_tasks_match_active = True
        running_task_definitions: List[str] = []
        try:
            running_list = self.ecs.list_tasks(
                cluster=self.ecs_cluster, serviceName=target, desiredStatus="RUNNING", maxResults=20
            )
            running_arns = running_list.get("taskArns", [])
            if isinstance(running_arns, list) and running_arns:
                r_resp = self.ecs.describe_tasks(cluster=self.ecs_cluster, tasks=running_arns)
                for rt in r_resp.get("tasks", []):
                    rtd = rt.get("taskDefinitionArn")
                    if rtd:
                        running_task_definitions.append(str(rtd))
                if running_task_definitions:
                    all_running_tasks_match_active = all(
                        rtd == active_td_arn for rtd in running_task_definitions
                    )
        except Exception:
            pass

        stopped_tasks: List[Dict[str, Any]] = []
        try:
            stopped_list = self.ecs.list_tasks(
                cluster=self.ecs_cluster, serviceName=target, desiredStatus="STOPPED", maxResults=5
            )
            arns = stopped_list.get("taskArns", [])
            if arns:
                tasks_resp = self.ecs.describe_tasks(cluster=self.ecs_cluster, tasks=arns)
                for t in tasks_resp.get("tasks", []):
                    stopped_tasks.append({
                        "task_arn": t.get("taskArn"),
                        "task_definition_arn": t.get("taskDefinitionArn"),
                        "last_status": t.get("lastStatus"),
                        "stopped_reason": t.get("stoppedReason"),
                        "stopped_at": t["stoppedAt"].isoformat() if isinstance(t.get("stoppedAt"), datetime) else None,
                    })
        except Exception:
            pass

        known_good = os.getenv("KNOWN_GOOD_TASK_DEFINITION_ARN", "").strip()
        is_known_good_active = bool(known_good and active_td_arn == known_good)

        return {
            "status": "ok",
            "timestamp": _utc_now().isoformat(),
            "cluster": self.ecs_cluster,
            "service": target,
            "desired_count": svc.get("desiredCount"),
            "running_count": svc.get("runningCount"),
            "pending_count": svc.get("pendingCount"),
            "active_task_definition": active_td_arn,
            "known_good_task_definition": known_good or None,
            "matches_known_good": is_known_good_active if known_good else None,
            "all_running_tasks_match_active": all_running_tasks_match_active,
            "running_task_definitions": running_task_definitions,
            "task_definition_details": td_details,
            "deployments": deployments,
            "deployment_in_progress": deployment_in_progress,
            "recent_revisions": recent_revisions,
            "stopped_tasks": stopped_tasks,
            "recent_service_events": [
                {
                    "created_at": e["createdAt"].isoformat() if isinstance(e.get("createdAt"), datetime) else str(e.get("createdAt", "")),
                    "message": e.get("message", ""),
                }
                for e in svc.get("events", [])[:5]
            ],
        }

    def wait_for_service_stable(
        self,
        service_name: Optional[str] = None,
        expected_task_definition: Optional[str] = None,
        expected_desired_count: Optional[int] = None,
        timeout_seconds: float = 120.0,
        poll_interval: float = 5.0,
    ) -> Dict[str, Any]:
        """Poll ECS until the intended task definition and desired count stabilize."""
        deadline = time.monotonic() + max(0.0, float(timeout_seconds))
        last_info: Dict[str, Any] = {}
        while True:
            info = self.get_deployment_history(service_name)
            last_info = info
            if info.get("status") == "ok":
                deployments = info.get("deployments") or []
                desired = int(info.get("desired_count") or 0)
                running = int(info.get("running_count") or 0)
                active_td = info.get("active_task_definition")
                primary = deployments[0] if deployments else {}
                rollout_state = primary.get("rollout_state")

                if any(d.get("rollout_state") == "FAILED" for d in deployments):
                    return {
                        "stable": False,
                        "status": "failed",
                        "reason": "ECS deployment entered FAILED rollout_state.",
                        "deployment": info,
                    }

                td_ok = (
                    not expected_task_definition
                    or (
                        active_td == expected_task_definition
                        and primary.get("task_definition") == expected_task_definition
                    )
                )
                count_ok = expected_desired_count is None or desired == int(expected_desired_count)
                tasks_ok = bool(info.get("all_running_tasks_match_active", True))
                stabilized = (
                    not info.get("deployment_in_progress")
                    and len(deployments) == 1
                    and rollout_state == "COMPLETED"
                    and running == desired
                    and running >= 1
                    and td_ok
                    and count_ok
                    and tasks_ok
                )
                if stabilized:
                    return {
                        "stable": True,
                        "status": "completed",
                        "active_task_definition": active_td,
                        "desired_count": desired,
                        "running_count": running,
                    }

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return {
                    "stable": False,
                    "status": "timeout",
                    "reason": (
                        f"ECS service did not stabilize within {timeout_seconds}s "
                        f"(expected_td={expected_task_definition}, active_td={last_info.get('active_task_definition')})."
                    ),
                    "deployment": last_info,
                }
            time.sleep(min(poll_interval, remaining))

    # ── Explicit Live Telemetry Contract ─────────────────────────────────

    @staticmethod
    def _paginate_query(table: Any, **kwargs: Any) -> tuple[int, List[Dict[str, Any]]]:
        """Execute a DynamoDB table.query across all LastEvaluatedKey pages."""
        total_count = 0
        items: List[Dict[str, Any]] = []
        params = dict(kwargs)
        while True:
            resp = table.query(**params)
            if not isinstance(resp, dict):
                break
            page_items = resp.get("Items")
            if isinstance(page_items, list):
                items.extend(page_items)
                total_count += len(page_items)
            else:
                total_count += int(resp.get("Count", 0))
            last_key = resp.get("LastEvaluatedKey")
            if not isinstance(last_key, dict) or not last_key:
                break
            params["ExclusiveStartKey"] = last_key
        return total_count, items

    @staticmethod
    def _summarize_unique_orders(items: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Deduplicate orders by order_id and exclude synthetic canary probes from customer totals."""
        by_order: Dict[str, Dict[str, Any]] = {}
        canary_completed = 0
        for item in items:
            oid = str(item.get("order_id") or "")
            if not oid:
                continue
            if item.get("is_canary") or oid.startswith("CANARY-"):
                if item.get("status") == "COMPLETED":
                    canary_completed += 1
                continue
            by_order[oid] = item

        counts = {"PENDING": 0, "COMPLETED": 0, "FAILED": 0}
        delayed_value_inr = 0.0
        for item in by_order.values():
            st = str(item.get("status") or "PENDING").upper()
            if st in counts:
                counts[st] += 1
            if st == "PENDING":
                delayed_value_inr += float(item.get("amount_inr", 0) or 0)

        total = counts["PENDING"] + counts["COMPLETED"] + counts["FAILED"]
        completion_rate = round((counts["COMPLETED"] / total) * 100.0, 2) if total > 0 else None
        return {
            "pending": counts["PENDING"],
            "completed": counts["COMPLETED"],
            "failed": counts["FAILED"],
            "total": total,
            "unique_orders": len(by_order),
            "canary_completed": canary_completed,
            "delayed_value_inr": round(delayed_value_inr, 2),
            "completion_rate_pct": completion_rate,
            "reconciled": counts["PENDING"] == 0 and counts["FAILED"] == 0,
        }

    def _query_orders_summary(self, run_id: Optional[str] = None) -> tuple[Optional[Dict[str, Any]], Optional[str]]:
        if not self.orders_table_name:
            return None, "AWS_ORDERS_TABLE is not configured"
        try:
            table = self.ddb.Table(self.orders_table_name)
            if run_id:
                _, items = self._paginate_query(
                    table,
                    IndexName="run_id-index",
                    KeyConditionExpression=Key("run_id").eq(run_id),
                )
                summary = self._summarize_unique_orders(items)
                summary["scope"] = "run"
                summary["run_id"] = run_id
                return summary, None

            counts: Dict[str, int] = {}
            all_items: List[Dict[str, Any]] = []
            items_returned = False
            for st in ("PENDING", "COMPLETED", "FAILED"):
                cnt, st_items = self._paginate_query(
                    table,
                    IndexName="status-index",
                    KeyConditionExpression=Key("status").eq(st),
                )
                if st_items:
                    items_returned = True
                    for it in st_items:
                        it_copy = dict(it)
                        it_copy.setdefault("status", st)
                        all_items.append(it_copy)
                counts[st] = cnt

            if items_returned:
                non_canary = [
                    it for it in all_items
                    if not it.get("is_canary")
                    and not str(it.get("order_id") or "").startswith("CANARY-")
                    and not str(it.get("run_id") or "").startswith("canary")
                ]
                run_candidates = [it for it in non_canary if it.get("run_id")]
                active_run_id: Optional[str] = None
                if run_candidates:
                    latest_item = max(
                        run_candidates,
                        key=lambda it: str(it.get("updated_at") or it.get("created_at") or ""),
                    )
                    active_run_id = str(latest_item.get("run_id"))
                    scoped_items = [it for it in non_canary if str(it.get("run_id") or "") == active_run_id]
                else:
                    scoped_items = non_canary
                summary = self._summarize_unique_orders(scoped_items)
                summary["scope"] = "run" if active_run_id else "unique"
                if active_run_id:
                    summary["run_id"] = active_run_id
                return summary, None

            delayed_value_inr = 0.0
            if counts["PENDING"] > 0:
                _, pending_items = self._paginate_query(
                    table,
                    IndexName="status-index",
                    KeyConditionExpression=Key("status").eq("PENDING"),
                    ProjectionExpression="order_id, amount_inr",
                )
                seen_pending: Dict[str, float] = {}
                for idx, item in enumerate(pending_items):
                    oid = str(item.get("order_id") or f"anon-{idx}")
                    if oid not in seen_pending:
                        seen_pending[oid] = float(item.get("amount_inr", 0) or 0)
                delayed_value_inr = sum(seen_pending.values())

            total = counts["PENDING"] + counts["COMPLETED"] + counts["FAILED"]
            completion_rate = round((counts["COMPLETED"] / total) * 100.0, 2) if total > 0 else None
            return {
                "scope": "global",
                "pending": counts["PENDING"],
                "completed": counts["COMPLETED"],
                "failed": counts["FAILED"],
                "total": total,
                "delayed_value_inr": round(delayed_value_inr, 2),
                "completion_rate_pct": completion_rate,
                "reconciled": counts["PENDING"] == 0 and counts["FAILED"] == 0,
            }, None
        except Exception as exc:
            return None, f"DynamoDB order query failed: {type(exc).__name__}: {exc}"

    def reconcile_orders(self, run_ids: Optional[List[str]] = None) -> Dict[str, Any]:
        """Run-scoped DynamoDB order reconciliation with pagination and unique order counting."""
        if not self.orders_table_name:
            return {"reconciled": False, "reason": "AWS_ORDERS_TABLE is not configured"}

        scoped_runs = [r for r in (run_ids or []) if r and not str(r).startswith("canary")]
        if not scoped_runs:
            env_run = (os.getenv("STRANDSOPS_ACTIVE_RUN_ID") or "").strip()
            if env_run:
                scoped_runs = [env_run]

        if not scoped_runs:
            summary, err = self._query_orders_summary()
            if err or summary is None:
                return {"reconciled": False, "scope": "global", "error": err or "Unavailable"}
            return summary

        table = self.ddb.Table(self.orders_table_name)
        all_items: List[Dict[str, Any]] = []
        per_run: Dict[str, Dict[str, Any]] = {}
        try:
            for rid in scoped_runs:
                _, items = self._paginate_query(
                    table,
                    IndexName="run_id-index",
                    KeyConditionExpression=Key("run_id").eq(rid),
                )
                all_items.extend(items)
                per_run[rid] = self._summarize_unique_orders(items)
            combined = self._summarize_unique_orders(all_items)
            combined["scope"] = "run"
            combined["run_ids"] = scoped_runs
            combined["runs"] = per_run
            return combined
        except Exception as exc:
            return {"reconciled": False, "scope": "run", "run_ids": scoped_runs, "error": f"{type(exc).__name__}: {exc}"}

    def _query_sqs_metrics(self) -> tuple[Dict[str, Any], List[str]]:
        reasons: List[str] = []
        queue_name = _queue_name_from_url(self.sqs_queue_url, "strandops-festive-orders")
        dlq_name = _queue_name_from_url(self.dlq_url, "strandops-festive-orders-dlq")
        visible: Optional[int] = None
        not_visible: Optional[int] = None
        delayed: Optional[int] = None
        dlq_count: Optional[int] = None

        if not self.sqs_queue_url:
            reasons.append("AWS_SQS_QUEUE_URL is not configured")
        else:
            try:
                attrs = self.sqs.get_queue_attributes(
                    QueueUrl=self.sqs_queue_url,
                    AttributeNames=[
                        "ApproximateNumberOfMessages",
                        "ApproximateNumberOfMessagesNotVisible",
                        "ApproximateNumberOfMessagesDelayed",
                    ],
                ).get("Attributes", {})
                visible = int(attrs["ApproximateNumberOfMessages"]) if "ApproximateNumberOfMessages" in attrs else None
                not_visible = int(attrs["ApproximateNumberOfMessagesNotVisible"]) if "ApproximateNumberOfMessagesNotVisible" in attrs else None
                delayed = int(attrs["ApproximateNumberOfMessagesDelayed"]) if "ApproximateNumberOfMessagesDelayed" in attrs else None
            except Exception as exc:
                reasons.append(f"SQS get_queue_attributes failed: {type(exc).__name__}: {exc}")

        if self.dlq_url:
            try:
                dlq_attrs = self.sqs.get_queue_attributes(
                    QueueUrl=self.dlq_url,
                    AttributeNames=["ApproximateNumberOfMessages"],
                ).get("Attributes", {})
                dlq_count = int(dlq_attrs["ApproximateNumberOfMessages"]) if "ApproximateNumberOfMessages" in dlq_attrs else None
            except Exception as exc:
                reasons.append(f"SQS DLQ get_queue_attributes failed: {type(exc).__name__}: {exc}")

        return {
            "queue_name": queue_name,
            "dlq_name": dlq_name,
            "approximate_messages_visible": visible,
            "approximate_messages_not_visible": not_visible,
            "approximate_messages_delayed": delayed,
            "dlq_count": dlq_count,
        }, reasons

    def _query_cloudwatch_metrics(self, queue_name: str) -> tuple[Dict[str, Any], List[str]]:
        now = _utc_now()
        start = now - timedelta(minutes=5)
        freshness_sec = int(os.getenv("EVIDENCE_FRESHNESS_SECONDS", "300"))
        reasons: List[str] = []

        queries = [
            {
                "Id": "orders_processed",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "StrandsOps/FestiveOrders",
                        "MetricName": "OrdersProcessed",
                        "Dimensions": [{"Name": "Service", "Value": self.ecs_service}],
                    },
                    "Period": 60,
                    "Stat": "Sum",
                },
            },
            {
                "Id": "order_errors",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "StrandsOps/FestiveOrders",
                        "MetricName": "OrderProcessingErrors",
                        "Dimensions": [{"Name": "Service", "Value": self.ecs_service}],
                    },
                    "Period": 60,
                    "Stat": "Sum",
                },
            },
            {
                "Id": "latency_p50",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "StrandsOps/FestiveOrders",
                        "MetricName": "ProcessingLatencyMs",
                        "Dimensions": [{"Name": "Service", "Value": self.ecs_service}],
                    },
                    "Period": 60,
                    "Stat": "p50",
                },
            },
            {
                "Id": "latency_p95",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "StrandsOps/FestiveOrders",
                        "MetricName": "ProcessingLatencyMs",
                        "Dimensions": [{"Name": "Service", "Value": self.ecs_service}],
                    },
                    "Period": 60,
                    "Stat": "p95",
                },
            },
            {
                "Id": "latency_p99",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "StrandsOps/FestiveOrders",
                        "MetricName": "ProcessingLatencyMs",
                        "Dimensions": [{"Name": "Service", "Value": self.ecs_service}],
                    },
                    "Period": 60,
                    "Stat": "p99",
                },
            },
            {
                "Id": "latency_avg",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "StrandsOps/FestiveOrders",
                        "MetricName": "ProcessingLatencyMs",
                        "Dimensions": [{"Name": "Service", "Value": self.ecs_service}],
                    },
                    "Period": 60,
                    "Stat": "Average",
                },
            },
            {
                "Id": "latency_max",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "StrandsOps/FestiveOrders",
                        "MetricName": "ProcessingLatencyMs",
                        "Dimensions": [{"Name": "Service", "Value": self.ecs_service}],
                    },
                    "Period": 60,
                    "Stat": "Maximum",
                },
            },
            {
                "Id": "oldest_msg_age",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "AWS/SQS",
                        "MetricName": "ApproximateAgeOfOldestMessage",
                        "Dimensions": [{"Name": "QueueName", "Value": queue_name}],
                    },
                    "Period": 60,
                    "Stat": "Maximum",
                },
            },
            {
                "Id": "ecs_cpu",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "AWS/ECS",
                        "MetricName": "CPUUtilization",
                        "Dimensions": [
                            {"Name": "ClusterName", "Value": self.ecs_cluster},
                            {"Name": "ServiceName", "Value": self.ecs_service},
                        ],
                    },
                    "Period": 60,
                    "Stat": "Average",
                },
            },
            {
                "Id": "ecs_mem",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "AWS/ECS",
                        "MetricName": "MemoryUtilization",
                        "Dimensions": [
                            {"Name": "ClusterName", "Value": self.ecs_cluster},
                            {"Name": "ServiceName", "Value": self.ecs_service},
                        ],
                    },
                    "Period": 60,
                    "Stat": "Average",
                },
            },
        ]

        try:
            res = self.cw.get_metric_data(
                MetricDataQueries=queries,
                StartTime=start,
                EndTime=now,
                ScanBy="TimestampDescending",
            )
        except Exception as exc:
            reasons.append(f"CloudWatch get_metric_data failed: {type(exc).__name__}: {exc}")
            return {
                "orders_processed_5m": None,
                "order_errors_5m": None,
                "error_rate_pct": None,
                "error_rate_5m_pct": None,
                "latency_avg_ms": None,
                "latency_max_ms": None,
                "p50_latency_ms": None,
                "p95_latency_ms": None,
                "p99_latency_ms": None,
                "oldest_message_age_sec": None,
                "cpu_utilization_pct": None,
                "memory_utilization_pct": None,
                "metric_timestamp": None,
                "app_metric_timestamp": None,
                "app_metrics_fresh": False,
                "fresh": False,
            }, reasons

        _APP_METRIC_IDS = {
            "orders_processed",
            "order_errors",
            "latency_p50",
            "latency_p95",
            "latency_p99",
            "latency_avg",
            "latency_max",
        }
        by_id: Dict[str, Dict[str, Any]] = {}
        latest_ts: Optional[datetime] = None
        app_latest_ts: Optional[datetime] = None
        for r in res.get("MetricDataResults", []):
            vals = r.get("Values", [])
            tss = r.get("Timestamps", [])
            by_id[r["Id"]] = {"values": vals, "timestamps": tss}
            if tss and isinstance(tss[0], datetime):
                ts = tss[0] if tss[0].tzinfo else tss[0].replace(tzinfo=timezone.utc)
                if latest_ts is None or ts > latest_ts:
                    latest_ts = ts
                if r["Id"] in _APP_METRIC_IDS and (app_latest_ts is None or ts > app_latest_ts):
                    app_latest_ts = ts

        processed_vals = by_id.get("orders_processed", {}).get("values", [])
        processed_tss = by_id.get("orders_processed", {}).get("timestamps", [])
        error_vals = by_id.get("order_errors", {}).get("values", [])
        error_tss = by_id.get("order_errors", {}).get("timestamps", [])

        orders_processed_5m = int(sum(processed_vals)) if processed_vals else None
        order_errors_5m = int(sum(error_vals)) if error_vals else None

        error_rate_5m_pct: Optional[float] = None
        if orders_processed_5m is not None or order_errors_5m is not None:
            p5 = orders_processed_5m or 0
            e5 = order_errors_5m or 0
            t5 = p5 + e5
            error_rate_5m_pct = round((e5 / t5) * 100.0, 2) if t5 > 0 else None

        # Compute current error_rate_pct from the latest 60s bucket so post-rollback
        # recovery isn't poisoned by pre-rollback errors earlier in the 5m window.
        # Zero-denominator (0 processed and 0 errors) returns None rather than 0.0%.
        error_rate_pct: Optional[float] = None
        if processed_vals or error_vals:
            raw_p_ts = processed_tss[0] if processed_tss else None
            raw_e_ts = error_tss[0] if error_tss else None
            latest_p_ts = (raw_p_ts if raw_p_ts.tzinfo else raw_p_ts.replace(tzinfo=timezone.utc)) if isinstance(raw_p_ts, datetime) else None
            latest_e_ts = (raw_e_ts if raw_e_ts.tzinfo else raw_e_ts.replace(tzinfo=timezone.utc)) if isinstance(raw_e_ts, datetime) else None
            if latest_p_ts and latest_e_ts:
                if abs((latest_p_ts - latest_e_ts).total_seconds()) < 60:
                    p_cur = float(processed_vals[0])
                    e_cur = float(error_vals[0])
                elif latest_p_ts > latest_e_ts:
                    p_cur = float(processed_vals[0])
                    e_cur = 0.0
                else:
                    p_cur = 0.0
                    e_cur = float(error_vals[0])
            else:
                p_cur = float(processed_vals[0]) if processed_vals else 0.0
                e_cur = float(error_vals[0]) if error_vals else 0.0
            cur_total = p_cur + e_cur
            error_rate_pct = round((e_cur / cur_total) * 100.0, 2) if cur_total > 0 else None

        lat_p50_vals = by_id.get("latency_p50", {}).get("values", [])
        lat_p95_vals = by_id.get("latency_p95", {}).get("values", [])
        lat_p99_vals = by_id.get("latency_p99", {}).get("values", [])
        lat_avg_vals = by_id.get("latency_avg", {}).get("values", [])
        lat_max_vals = by_id.get("latency_max", {}).get("values", [])
        age_vals = by_id.get("oldest_msg_age", {}).get("values", [])
        cpu_vals = by_id.get("ecs_cpu", {}).get("values", [])
        mem_vals = by_id.get("ecs_mem", {}).get("values", [])

        fresh = False
        app_metrics_fresh = False
        if latest_ts is not None:
            fresh = (now - latest_ts).total_seconds() <= freshness_sec
            if not fresh:
                reasons.append(f"Latest CloudWatch datapoint is older than {freshness_sec}s ({latest_ts.isoformat()})")
        else:
            reasons.append("No recent CloudWatch datapoints returned in last 5 minutes")

        if app_latest_ts is not None:
            app_metrics_fresh = (now - app_latest_ts).total_seconds() <= freshness_sec

        return {
            "orders_processed_5m": orders_processed_5m,
            "order_errors_5m": order_errors_5m,
            "error_rate_pct": error_rate_pct,
            "error_rate_5m_pct": error_rate_5m_pct,
            "latency_avg_ms": round(float(lat_avg_vals[0]), 2) if lat_avg_vals else None,
            "latency_max_ms": round(float(lat_max_vals[0]), 2) if lat_max_vals else None,
            "p50_latency_ms": round(float(lat_p50_vals[0]), 2) if lat_p50_vals else None,
            "p95_latency_ms": round(float(lat_p95_vals[0]), 2) if lat_p95_vals else None,
            "p99_latency_ms": round(float(lat_p99_vals[0]), 2) if lat_p99_vals else None,
            "oldest_message_age_sec": round(float(age_vals[0]), 1) if age_vals else None,
            "cpu_utilization_pct": round(float(cpu_vals[0]), 1) if cpu_vals else None,
            "memory_utilization_pct": round(float(mem_vals[0]), 1) if mem_vals else None,
            "metric_timestamp": latest_ts.isoformat() if latest_ts else None,
            "app_metric_timestamp": app_latest_ts.isoformat() if app_latest_ts else None,
            "app_metrics_fresh": app_metrics_fresh,
            "fresh": fresh,
        }, reasons

    def _query_alarm_state(self) -> Dict[str, Any]:
        try:
            alarm_names = [self.alarm_name]
            if self.error_alarm_name and self.error_alarm_name not in alarm_names:
                alarm_names.append(self.error_alarm_name)
            resp = self.cw.describe_alarms(AlarmNames=alarm_names)
            alarms = resp.get("MetricAlarms", [])
            if not alarms:
                return {
                    "alarm_name": self.alarm_name,
                    "state": "UNAVAILABLE",
                    "state_reason": f"Alarm '{self.alarm_name}' not found",
                }
            active_alarm = next((a for a in alarms if a.get("StateValue") == "ALARM"), alarms[0])
            updated = active_alarm.get("StateUpdatedTimestamp")
            return {
                "alarm_name": active_alarm.get("AlarmName", self.alarm_name),
                "state": active_alarm.get("StateValue", "UNKNOWN"),
                "state_reason": active_alarm.get("StateReason", ""),
                "updated_at": updated.isoformat() if isinstance(updated, datetime) else None,
            }
        except Exception as exc:
            return {
                "alarm_name": self.alarm_name,
                "state": "UNAVAILABLE",
                "state_reason": f"describe_alarms failed: {type(exc).__name__}: {exc}",
            }

    def live_telemetry_snapshot(self, service_name: Optional[str] = None) -> Dict[str, Any]:
        """Return explicit live AWS telemetry snapshot with honest data_quality and nulls."""
        target = (service_name or self.ecs_service).strip()
        now = _utc_now()
        reasons: List[str] = []

        ecs_info = self.get_deployment_history(target)
        ecs_ok = ecs_info.get("status") == "ok"
        if not ecs_ok:
            reasons.append(ecs_info.get("error", "ECS telemetry unavailable"))

        sqs_info, sqs_reasons = self._query_sqs_metrics()
        reasons.extend(sqs_reasons)

        cw_info, cw_reasons = self._query_cloudwatch_metrics(sqs_info["queue_name"])
        reasons.extend(cw_reasons)

        orders_info, orders_reason = self._query_orders_summary()
        if orders_reason:
            reasons.append(orders_reason)

        alarm_info = self._query_alarm_state()

        if not ecs_ok and sqs_info["approximate_messages_visible"] is None and cw_info["metric_timestamp"] is None:
            data_quality = "unavailable"
        elif not ecs_ok or sqs_info["approximate_messages_visible"] is None or not cw_info["fresh"]:
            data_quality = "stale"
        else:
            data_quality = "fresh"

        return {
            "source": "aws-live",
            "timestamp": now.isoformat(),
            "data_quality": data_quality,
            "reasons": reasons,
            "cluster": self.ecs_cluster,
            "service": target,
            "ecs": ecs_info,
            "sqs": sqs_info,
            "metrics": cw_info,
            "orders": orders_info,
            "alarm": alarm_info,
        }

    def get_telemetry(self, service_name: Optional[str] = None) -> List[MetricSnapshot]:
        """Fetch real AWS telemetry as MetricSnapshot objects; never fabricate defaults."""
        if service_name:
            norm = service_name.strip().lower().replace(" ", "-").replace("_", "-")
            if not self._is_allowlisted_service(norm):
                self.last_telemetry_error = f"Service '{service_name}' not in allowlisted services {self._allowed_services()}"
                return []

        snap = self.live_telemetry_snapshot(service_name)
        if snap["data_quality"] == "unavailable":
            self.last_telemetry_error = "; ".join(snap["reasons"]) or "AWS telemetry unavailable"
            return []

        self.last_telemetry_error = None
        metrics = snap["metrics"]
        ecs_info = snap["ecs"]
        sqs_info = snap["sqs"]
        alarm_state = snap["alarm"].get("state")

        err_pct = metrics.get("error_rate_pct")
        p50_ms = metrics.get("p50_latency_ms")
        p95_ms = metrics.get("p95_latency_ms")
        p99_ms = metrics.get("p99_latency_ms")
        lat_avg_ms = metrics.get("latency_avg_ms")
        lat_max_ms = metrics.get("latency_max_ms")
        processed_5m = metrics.get("orders_processed_5m")

        # Only build a MetricSnapshot when real CloudWatch measurements exist;
        # never invent 0.0ms / 0.0% healthy defaults when metrics are missing.
        if err_pct is None and p99_ms is None and lat_avg_ms is None and lat_max_ms is None:
            self.last_telemetry_error = "No CloudWatch error or latency datapoints available"
            return []

        rps = round(float(processed_5m) / 300.0, 2) if processed_5m is not None else None
        mem_pct = metrics.get("memory_utilization_pct")
        mem_limit_mib = (ecs_info.get("task_definition_details") or {}).get("memory_mib")
        mem_mb = (
            round((float(mem_pct) / 100.0) * float(mem_limit_mib), 1)
            if (mem_pct is not None and mem_limit_mib)
            else None
        )
        cpu_pct = float(metrics["cpu_utilization_pct"]) if metrics.get("cpu_utilization_pct") is not None else None

        running = ecs_info.get("running_count") or 0
        desired = ecs_info.get("desired_count") or 0
        visible = sqs_info.get("approximate_messages_visible") or 0

        if running == 0 or (err_pct is not None and err_pct > 5.0) or alarm_state == "ALARM":
            health = ServiceHealth.CRITICAL
        elif is_sla_breached(err_pct, p99_ms) or visible >= 30 or running < desired or err_pct is None:
            health = ServiceHealth.DEGRADED
        else:
            health = ServiceHealth.HEALTHY

        return [
            MetricSnapshot(
                service_name=self.ecs_service,
                p50_latency_ms=p50_ms,
                p95_latency_ms=p95_ms,
                p99_latency_ms=p99_ms,
                latency_avg_ms=lat_avg_ms,
                latency_max_ms=lat_max_ms,
                error_rate_pct=err_pct,
                requests_per_sec=rps,
                memory_usage_mb=mem_mb,
                memory_utilization_pct=float(mem_pct) if mem_pct is not None else None,
                cpu_usage_pct=cpu_pct,
                status=health,
            )
        ]

    def get_logs(self, service_name: Optional[str] = None, limit: int = 20) -> List[StructuredLog]:
        """Fetch real CloudWatch Logs events; record explicit error if AWS Logs fails."""
        if service_name:
            norm = service_name.strip().lower().replace(" ", "-").replace("_", "-")
            if not self._is_allowlisted_service(norm):
                self.last_logs_error = f"Service '{service_name}' not in allowlisted services {self._allowed_services()}"
                return []

        entries: List[StructuredLog] = []
        start_ms = int((_utc_now() - timedelta(minutes=30)).timestamp() * 1000)
        try:
            res = self.logs_client.filter_log_events(
                logGroupName=self.log_group_name,
                startTime=start_ms,
                filterPattern='?"ERROR" ?"WARN" ?"FATAL" ?"Exception"',
                limit=max(1, min(limit, 100)),
            )
            self.last_logs_error = None
        except Exception as exc:
            self.last_logs_error = f"CloudWatch Logs filter_log_events failed: {type(exc).__name__}: {exc}"
            raise LiveAWSProviderError(self.last_logs_error) from exc

        for event in res.get("events", []):
            raw_msg = event.get("message", "")
            ts = datetime.fromtimestamp(event["timestamp"] / 1000, tz=timezone.utc).isoformat()
            parsed: Dict[str, Any] = {}
            try:
                candidate = json.loads(raw_msg)
                if isinstance(candidate, dict):
                    parsed = candidate
            except Exception:
                parsed = {}

            lvl_str = str(parsed.get("level", "")).upper()
            if lvl_str not in ("INFO", "WARN", "ERROR", "FATAL"):
                lvl_str = "ERROR" if ("ERROR" in raw_msg or "Exception" in raw_msg) else "WARN" if "WARN" in raw_msg else "INFO"

            entries.append(
                StructuredLog(
                    timestamp=str(parsed.get("timestamp") or ts),
                    service=str(parsed.get("service") or self.ecs_service),
                    level=LogSeverity(lvl_str),
                    trace_id=str(parsed.get("sqs_message_id") or parsed.get("order_id") or event.get("eventId", "cw-event")),
                    message=str(parsed.get("message") or raw_msg),
                    error_type=parsed.get("error_type"),
                    metadata={
                        k: v
                        for k, v in parsed.items()
                        if k in ("worker_revision", "worker_id", "order_id", "run_id", "latency_ms")
                    },
                )
            )
        return entries

    def get_queue_state(self) -> QueueState:
        """Query real SQS queue depth and DLQ counters; raise explicit error when unconfigured or failing."""
        sqs_info, reasons = self._query_sqs_metrics()
        if sqs_info["approximate_messages_visible"] is None:
            msg = "; ".join(reasons) or "SQS queue metrics unavailable"
            self.last_queue_error = msg
            raise LiveAWSProviderError(msg)

        self.last_queue_error = None
        return QueueState(
            queue_name=sqs_info["queue_name"],
            approximate_messages_visible=int(sqs_info["approximate_messages_visible"]),
            approximate_messages_not_visible=int(sqs_info["approximate_messages_not_visible"] or 0),
            approximate_messages_delayed=int(sqs_info["approximate_messages_delayed"] or 0),
            dead_letter_queue_name=sqs_info["dlq_name"],
            dead_letter_count=int(sqs_info["dlq_count"] or 0),
            poison_pill_ids=[],
        )

    def get_topology(self) -> Dict[str, List[str]]:
        return self.dependencies

    # ── Bounded Live AWS Remediation Primitives ──────────────────────────

    def scale_service_instances(self, service_name: str, delta: int) -> Dict[str, object]:
        """Adjust ECS service desiredCount within strict sandbox bounds."""
        norm = service_name.strip().lower().replace(" ", "-").replace("_", "-")
        if not self._is_allowlisted_service(norm):
            return {
                "status": "blocked",
                "provider": "aws",
                "service": norm,
                "message": f"Target service '{service_name}' is not allowlisted ({self._allowed_services()}).",
            }

        max_workers = self._max_worker_count()
        min_workers = self._min_worker_count()
        max_delta = self._max_scale_delta()

        if delta == 0:
            return {
                "status": "blocked",
                "provider": "aws",
                "service": norm,
                "message": "Scale delta cannot be 0.",
            }
        if abs(delta) > max_delta:
            return {
                "status": "blocked",
                "provider": "aws",
                "service": norm,
                "requested_delta": delta,
                "max_scale_delta": max_delta,
                "message": f"Blocked: requested delta {delta} exceeds MAX_SCALE_DELTA={max_delta}.",
            }

        try:
            desc = self.ecs.describe_services(cluster=self.ecs_cluster, services=[norm])
            services = desc.get("services", [])
            if not services:
                return {
                    "status": "error",
                    "provider": "aws",
                    "service": norm,
                    "message": f"ECS service '{norm}' not found in cluster '{self.ecs_cluster}'.",
                }
            svc = services[0]
            deployments = svc.get("deployments", [])
            if len(deployments) > 1 or any(d.get("rolloutState") == "IN_PROGRESS" for d in deployments):
                return {
                    "status": "blocked",
                    "provider": "aws",
                    "service": norm,
                    "message": "Blocked: an ECS deployment is currently IN_PROGRESS.",
                }

            current_desired = int(svc.get("desiredCount", 1))
            target_count = current_desired + int(delta)
            if target_count > max_workers or target_count < min_workers:
                return {
                    "status": "blocked",
                    "provider": "aws",
                    "service": norm,
                    "current_desired_count": current_desired,
                    "requested_desired_count": target_count,
                    "allowed_range": [min_workers, max_workers],
                    "message": (
                        f"Blocked: requested desiredCount={target_count} is outside "
                        f"sandbox bounds [{min_workers}, {max_workers}]."
                    ),
                }

            upd = self.ecs.update_service(
                cluster=self.ecs_cluster,
                service=norm,
                desiredCount=target_count,
            )
            request_id = upd.get("ResponseMetadata", {}).get("RequestId")
            return {
                "status": "success",
                "provider": "aws",
                "cluster": self.ecs_cluster,
                "service": norm,
                "previous_desired_count": current_desired,
                "new_desired_count": target_count,
                "delta_applied": delta,
                "aws_request_id": request_id,
                "action": f"ECS desiredCount updated {current_desired} -> {target_count}",
            }
        except (ClientError, BotoCoreError, Exception) as exc:
            return {
                "status": "error",
                "provider": "aws",
                "service": norm,
                "message": f"ECS update_service failed: {type(exc).__name__}: {exc}",
            }

    def redrive_dlq_orders(self, max_messages: int = 200) -> Dict[str, Any]:
        """Redrive valid festive order messages from DLQ back to the primary orders queue."""
        if not self.dlq_url or not self.sqs_queue_url:
            return {
                "executed": False,
                "redriven_count": 0,
                "skipped_invalid_count": 0,
                "reason": "AWS_SQS_DLQ_URL or AWS_SQS_QUEUE_URL is not configured.",
            }

        redriven = 0
        skipped_invalid = 0
        seen_ids: set[str] = set()
        processed = 0
        try:
            while processed < max_messages:
                resp = self.sqs.receive_message(
                    QueueUrl=self.dlq_url,
                    MaxNumberOfMessages=min(10, max_messages - processed),
                    WaitTimeSeconds=0,
                    VisibilityTimeout=30,
                )
                messages = resp.get("Messages", [])
                if not isinstance(messages, list) or not messages:
                    break
                progressed = False
                for msg in messages:
                    processed += 1
                    mid = str(msg.get("MessageId") or msg.get("ReceiptHandle") or "")
                    if mid in seen_ids:
                        continue
                    seen_ids.add(mid)
                    progressed = True
                    body = msg.get("Body", "")
                    rh = msg.get("ReceiptHandle", "")
                    is_valid = False
                    try:
                        parsed = json.loads(body)
                        is_valid = isinstance(parsed, dict) and bool(parsed.get("order_id"))
                    except Exception:
                        is_valid = False

                    if is_valid:
                        self.sqs.send_message(QueueUrl=self.sqs_queue_url, MessageBody=body)
                        if rh:
                            self.sqs.delete_message(QueueUrl=self.dlq_url, ReceiptHandle=rh)
                        redriven += 1
                    else:
                        skipped_invalid += 1
                        if rh:
                            try:
                                self.sqs.change_message_visibility(
                                    QueueUrl=self.dlq_url,
                                    ReceiptHandle=rh,
                                    VisibilityTimeout=0,
                                )
                            except Exception:
                                pass
                if not progressed:
                    break
            return {
                "executed": True,
                "redriven_count": redriven,
                "skipped_invalid_count": skipped_invalid,
            }
        except Exception as exc:
            return {
                "executed": True,
                "redriven_count": redriven,
                "skipped_invalid_count": skipped_invalid,
                "error": f"{type(exc).__name__}: {exc}",
            }

    def rollback_service_config(
        self,
        service_name: str,
        target_version: str = "previous",
        wait_for_stable: bool = False,
        stabilize_timeout_seconds: float = 120.0,
    ) -> Dict[str, object]:
        """Roll back allowlisted ECS service strictly to an approved known-good task definition ARN."""
        norm = service_name.strip().lower().replace(" ", "-").replace("_", "-")
        if not self._is_allowlisted_service(norm):
            return {
                "status": "blocked",
                "provider": "aws",
                "service": norm,
                "message": f"Target service '{service_name}' is not allowlisted ({self._allowed_services()}).",
            }

        approved = self._approved_task_definitions()
        known_good = os.getenv("KNOWN_GOOD_TASK_DEFINITION_ARN", "").strip()
        if not approved:
            return {
                "status": "blocked",
                "provider": "aws",
                "service": norm,
                "message": "Blocked: KNOWN_GOOD_TASK_DEFINITION_ARN is not configured.",
            }

        tv = (target_version or "previous").strip()
        if tv.lower() in ("", "previous", "known-good", "known_good", "stable", "default"):
            chosen_arn = known_good or approved[0]
        elif tv in approved:
            chosen_arn = tv
        else:
            return {
                "status": "blocked",
                "provider": "aws",
                "service": norm,
                "requested_target_version": tv,
                "approved_task_definitions": approved,
                "message": f"Blocked: '{tv}' is not in APPROVED_TASK_DEFINITION_ARNS.",
            }

        try:
            desc = self.ecs.describe_services(cluster=self.ecs_cluster, services=[norm])
            services = desc.get("services", [])
            if not services:
                return {
                    "status": "error",
                    "provider": "aws",
                    "service": norm,
                    "message": f"ECS service '{norm}' not found in cluster '{self.ecs_cluster}'.",
                }
            current_td = services[0].get("taskDefinition", "")
            upd = self.ecs.update_service(
                cluster=self.ecs_cluster,
                service=norm,
                taskDefinition=chosen_arn,
            )
            request_id = upd.get("ResponseMetadata", {}).get("RequestId")
            stability_res: Optional[Dict[str, Any]] = None
            redrive_res: Optional[Dict[str, Any]] = None
            if wait_for_stable:
                stability_res = self.wait_for_service_stable(
                    norm,
                    expected_task_definition=chosen_arn,
                    timeout_seconds=stabilize_timeout_seconds,
                )
                if stability_res.get("stable"):
                    redrive_res = self.redrive_dlq_orders()

            out: Dict[str, object] = {
                "status": "success",
                "provider": "aws",
                "cluster": self.ecs_cluster,
                "service": norm,
                "previous_task_definition": current_td,
                "new_task_definition": chosen_arn,
                "rollback_version": chosen_arn,
                "aws_request_id": request_id,
                "action": f"ECS task definition reverted to {chosen_arn}",
            }
            if stability_res is not None:
                out["ecs_stabilization"] = stability_res
            if redrive_res is not None:
                out["dlq_redrive"] = redrive_res
            return out
        except (ClientError, BotoCoreError, Exception) as exc:
            return {
                "status": "error",
                "provider": "aws",
                "service": norm,
                "message": f"ECS rollback update_service failed: {type(exc).__name__}: {exc}",
            }

    def restart_service_instance(self, service_name: str) -> Dict[str, object]:
        """Restart/forceNewDeployment is disabled in live AWS mode (only scaling and rollback are permitted)."""
        return self._unsupported(
            "restart_service",
            service_name,
            "Live ECS forceNewDeployment is disabled; only bounded scaling and allowlisted rollback are permitted in live AWS mode.",
        )

    # ── Explicitly Unsupported Live Mutations (Never Fake Success) ───────

    def _unsupported(self, action: str, target: str, reason: str) -> Dict[str, object]:
        return {
            "status": "unsupported",
            "provider": "aws",
            "supported": False,
            "escalate": True,
            "action": action,
            "target": target,
            "message": reason,
        }

    def quarantine_queue_messages(self, queue_name: str, message_ids: List[str]) -> Dict[str, object]:
        return self._unsupported(
            "quarantine_messages",
            queue_name,
            "Live SQS message quarantine requires message receipt handles via DLQ redrive; unsupported in autonomous sandbox mode.",
        )

    def drain_service_traffic(self, service_name: str) -> Dict[str, object]:
        return self._unsupported(
            "drain_traffic",
            service_name,
            "Live ALB target-group draining is not provisioned on the SQS-backed worker service.",
        )

    def flush_cache(self, cache_cluster: str, key_pattern: str = "*") -> Dict[str, object]:
        return self._unsupported(
            "flush_cache",
            cache_cluster,
            "No ElastiCache/Redis cluster exists in the StrandsOps 2.0 AWS sandbox.",
        )

    def trip_circuit_breaker(self, service_name: str, shed_pct: int = 100) -> Dict[str, object]:
        return self._unsupported(
            "trip_circuit_breaker",
            service_name,
            "App Mesh / circuit-breaker traffic routing is not provisioned in the StrandsOps 2.0 AWS sandbox.",
        )

    def reroute_traffic(self, service_name: str, from_az: str, to_az: str) -> Dict[str, object]:
        return self._unsupported(
            "reroute_traffic",
            service_name,
            "Route 53 ARC / zonal traffic shifting is not provisioned in the StrandsOps 2.0 AWS sandbox.",
        )
