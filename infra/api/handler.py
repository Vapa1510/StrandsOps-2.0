"""Read-only AWS Lambda handler for StrandsOps 2.0 HTTP API.

Exposes strictly GET endpoints:
- GET /health
- GET /dashboard
- GET /incidents
- GET /incidents/{id}
- GET /incidents/{id}/postmortem

Non-negotiable rules:
- Zero mutations, zero Bedrock calls, zero chaos injection.
- Never fabricate AWS telemetry or fallback to simulator values.
- Explicit timestamps, data_quality ('fresh' | 'stale' | 'unavailable'), and null on missing metrics.
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional

import boto3
from boto3.dynamodb.conditions import Key
from botocore.config import Config

_CONTROL_CHARS_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")
_ARN_ACCOUNT_RE = re.compile(r"(arn:aws[a-z-]*:[^:\s]*:[^:\s]*:)\d{12}(:)")
_SQS_URL_RE = re.compile(r"https://sqs\.[a-z0-9-]+\.amazonaws\.com/\d{12}/([A-Za-z0-9._-]+)")
_AWS_KEY_RE = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")
_AWS_SECRET_RE = re.compile(r"(?i)(aws_secret_access_key|secret_key|session_token|authorization)\s*[:=]\s*\S+")
_SCRIPT_TAG_RE = re.compile(r"(?is)<\s*script[^>]*>.*?<\s*/\s*script\s*>")
_HTML_EVENT_RE = re.compile(r"(?i)\bon\w+\s*=\s*(?:\"[^\"]*\"|'[^']*'|[^\s>]+)")
_INCIDENT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{3,80}$")
MAX_DDB_SCAN_PAGES = 10
MAX_PATH_LENGTH = 256
MAX_QUERY_PARAMS = 8
MAX_QUERY_VALUE_LENGTH = 128


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _sanitize_text(value: Any, max_len: int = 2000) -> str:
    text = _CONTROL_CHARS_RE.sub(" ", str(value or ""))
    text = _SCRIPT_TAG_RE.sub("[removed]", text)
    text = _HTML_EVENT_RE.sub("", text)
    text = _ARN_ACCOUNT_RE.sub(r"\1***\2", text)
    text = _SQS_URL_RE.sub(r"sqs://\1", text)
    text = _AWS_KEY_RE.sub("[REDACTED_KEY]", text)
    text = _AWS_SECRET_RE.sub(r"\1=[REDACTED]", text)
    text = text.replace("[UNTRUSTED_LOG_DATA]", "").replace("[/UNTRUSTED_LOG_DATA]", "")
    text = text.strip()
    if len(text) > max_len:
        text = text[:max_len] + "...[truncated]"
    return text


def _sanitize_task_def_ref(raw_arn: Any) -> Optional[str]:
    if not raw_arn:
        return None
    s = str(raw_arn).strip()
    if "task-definition/" in s:
        return s.split("task-definition/", 1)[1]
    return _sanitize_text(s, max_len=120)


def _to_json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): _to_json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_json_safe(v) for v in value]
    return value


def _cors_headers(request_origin: Optional[str] = None) -> Dict[str, str]:
    raw_allowed = os.getenv("CORS_ALLOWED_ORIGINS", "*").strip()
    allowed_list = [o.strip() for o in raw_allowed.split(",") if o.strip()]
    allow_origin = "*"
    if "*" not in allowed_list and allowed_list:
        if request_origin and request_origin in allowed_list:
            allow_origin = request_origin
        else:
            allow_origin = allowed_list[0]
    return {
        "Content-Type": "application/json",
        "Access-Control-Allow-Origin": allow_origin,
        "Access-Control-Allow-Methods": "GET,OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type",
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
        "X-Frame-Options": "DENY",
        "Referrer-Policy": "no-referrer",
    }


def _response(status_code: int, body: Dict[str, Any], origin: Optional[str] = None) -> Dict[str, Any]:
    return {
        "statusCode": status_code,
        "headers": _cors_headers(origin),
        "body": json.dumps(_to_json_safe(body)),
    }


class ReadOnlyDashboardService:
    """Queries DynamoDB, ECS, SQS, and CloudWatch in read-only mode."""

    def __init__(
        self,
        region_name: Optional[str] = None,
        boto_session: Any = None,
    ) -> None:
        self.region = region_name or os.getenv("AWS_REGION", "us-east-1")
        self.cluster = os.getenv("AWS_ECS_CLUSTER", "strandops-hackathon")
        self.service = os.getenv("AWS_ECS_SERVICE", "festive-order-worker")
        self.queue_url = os.getenv("AWS_SQS_QUEUE_URL", "")
        self.dlq_url = os.getenv("AWS_SQS_DLQ_URL", "")
        self.orders_table_name = os.getenv("AWS_ORDERS_TABLE", "strandops-orders")
        self.incidents_table_name = os.getenv("AWS_INCIDENTS_TABLE", "strandops-incidents")
        self.alarm_name = os.getenv("AWS_ALARM_NAME", "strandops-order-backlog")
        self.error_alarm_name = os.getenv("AWS_ERROR_ALARM_NAME", "strandops-order-errors")
        self.known_good_td = os.getenv("KNOWN_GOOD_TASK_DEFINITION_ARN", "")

        session = boto_session or boto3.Session(region_name=self.region)
        cfg = Config(connect_timeout=3, read_timeout=6, retries={"max_attempts": 1})
        self.ecs = session.client("ecs", config=cfg)
        self.sqs = session.client("sqs", config=cfg)
        self.cw = session.client("cloudwatch", config=cfg)
        self.ddb = session.resource("dynamodb", config=cfg)

    def _get_item(self, table_name: str, key: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        try:
            resp = self.ddb.Table(table_name).get_item(Key=key)
            item = resp.get("Item")
            return _to_json_safe(item) if item else None
        except Exception:
            return None

    @staticmethod
    def _sanitize_heartbeat(hb: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        if not isinstance(hb, dict):
            return None
        return {
            "status": hb.get("status"),
            "active_incident_id": hb.get("active_incident_id"),
            "timestamp": hb.get("timestamp"),
        }

    @staticmethod
    def _sanitize_event(ev: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "step": ev.get("step"),
            "title": _sanitize_text(ev.get("title"), max_len=240),
            "details": _sanitize_text(ev.get("details"), max_len=1500),
            "status": ev.get("status"),
            "timestamp": ev.get("timestamp"),
        }

    @staticmethod
    def _sanitize_safety_check(sc: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "timestamp": sc.get("timestamp"),
            "action": sc.get("action"),
            "target": sc.get("target"),
            "status": sc.get("status"),
            "rule": sc.get("rule"),
        }

    @classmethod
    def _sanitize_incident(
        cls,
        item: Dict[str, Any],
        *,
        include_events: bool = False,
        include_postmortem: bool = False,
    ) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "incident_id": item.get("incident_id"),
            "title": _sanitize_text(item.get("title"), max_len=240),
            "severity": item.get("severity"),
            "status": item.get("status"),
            "alarm_name": item.get("alarm_name"),
            "trigger_source": _sanitize_text(item.get("trigger_source"), max_len=80),
            "affected_services": item.get("affected_services") or [],
            "detected_at": item.get("detected_at"),
            "updated_at": item.get("updated_at"),
            "resolved_at": item.get("resolved_at"),
            "mttr_seconds": item.get("mttr_seconds"),
            "root_cause": _sanitize_text(item.get("root_cause"), max_len=1500) if item.get("root_cause") else None,
            "remediation_summary": (
                _sanitize_text(item.get("remediation_summary"), max_len=500)
                if item.get("remediation_summary")
                else None
            ),
            "safety_checks": [
                cls._sanitize_safety_check(sc)
                for sc in (item.get("safety_checks") or [])
                if isinstance(sc, dict)
            ],
        }
        if include_postmortem and item.get("postmortem_markdown"):
            out["postmortem_markdown"] = _sanitize_text(item.get("postmortem_markdown"), max_len=12000)
        if include_events:
            out["events"] = [
                cls._sanitize_event(e)
                for e in (item.get("events") or [])
                if isinstance(e, dict)
            ]
        return out

    @staticmethod
    def _paginate_query(table: Any, max_pages: int = MAX_DDB_SCAN_PAGES, **kwargs: Any) -> tuple[int, List[Dict[str, Any]]]:
        total_count = 0
        items: List[Dict[str, Any]] = []
        params = dict(kwargs)
        pages = 0
        while pages < max_pages:
            pages += 1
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

    def get_health(self) -> Dict[str, Any]:
        hb = self._get_item(
            self.incidents_table_name,
            {"incident_id": "SYSTEM#HEARTBEAT", "item_type": "AGENT"},
        )
        return {
            "status": "ok",
            "read_only": True,
            "mode": "aws-live",
            "timestamp": _utc_now().isoformat(),
            "region": self.region,
            "cluster": self.cluster,
            "service": self.service,
            "agent_heartbeat": self._sanitize_heartbeat(hb),
        }

    def list_incidents(self, limit: int = 20) -> List[Dict[str, Any]]:
        clamped = max(1, min(limit, 50))
        table = self.ddb.Table(self.incidents_table_name)
        raw_items: List[Dict[str, Any]] = []
        scan_kwargs: Dict[str, Any] = {
            "FilterExpression": "item_type = :meta",
            "ExpressionAttributeValues": {":meta": "METADATA"},
        }
        pages = 0
        while pages < MAX_DDB_SCAN_PAGES:
            pages += 1
            resp = table.scan(**scan_kwargs)
            if not isinstance(resp, dict):
                break
            for item in resp.get("Items", []):
                iid = str(item.get("incident_id", ""))
                if iid.startswith(("SYSTEM#", "LOCK#", "IDEMPOTENCY#")):
                    continue
                raw_items.append(_to_json_safe(item))
            last_key = resp.get("LastEvaluatedKey")
            if not isinstance(last_key, dict) or not last_key:
                break
            scan_kwargs["ExclusiveStartKey"] = last_key
        raw_items.sort(key=lambda x: str(x.get("detected_at", "")), reverse=True)
        return [self._sanitize_incident(i, include_events=False, include_postmortem=False) for i in raw_items[:clamped]]

    def get_incident_detail(self, incident_id: str) -> Optional[Dict[str, Any]]:
        if not _INCIDENT_ID_RE.match(str(incident_id or "")):
            return None
        table = self.ddb.Table(self.incidents_table_name)
        _, raw_items = self._paginate_query(
            table,
            KeyConditionExpression=Key("incident_id").eq(incident_id),
        )
        items = [_to_json_safe(i) for i in raw_items]
        if not items:
            return None
        meta = next((i for i in items if i.get("item_type") == "METADATA"), None)
        if not meta:
            return None
        events = sorted(
            [i for i in items if str(i.get("item_type", "")).startswith("EVENT#")],
            key=lambda x: str(x.get("item_type", "")),
        )
        meta["events"] = events
        return self._sanitize_incident(meta, include_events=True, include_postmortem=True)

    def get_dashboard(self) -> Dict[str, Any]:
        now = _utc_now()
        reasons: List[str] = []

        # 1. ECS status
        ecs_data: Dict[str, Any] = {
            "status": "unavailable",
            "desired_count": None,
            "running_count": None,
            "pending_count": None,
            "active_task_definition": None,
            "known_good_task_definition": self.known_good_td or None,
            "deployment_in_progress": None,
        }
        try:
            desc = self.ecs.describe_services(cluster=self.cluster, services=[self.service])
            svcs = desc.get("services", [])
            if svcs:
                s = svcs[0]
                deps = s.get("deployments", [])
                ecs_data = {
                    "status": "ok",
                    "desired_count": s.get("desiredCount"),
                    "running_count": s.get("runningCount"),
                    "pending_count": s.get("pendingCount"),
                    "active_task_definition": _sanitize_task_def_ref(s.get("taskDefinition")),
                    "known_good_task_definition": _sanitize_task_def_ref(self.known_good_td),
                    "matches_known_good": (
                        s.get("taskDefinition") == self.known_good_td if self.known_good_td else None
                    ),
                    "deployment_in_progress": len(deps) > 1 or any(
                        d.get("rolloutState") == "IN_PROGRESS" for d in deps
                    ),
                }
            else:
                reasons.append(f"ECS service '{self.service}' not found")
        except Exception as exc:
            reasons.append(f"ECS describe_services error: {type(exc).__name__}")

        # 2. SQS queue status
        sqs_data: Dict[str, Any] = {
            "queue_name": self.queue_url.rstrip("/").split("/")[-1] if self.queue_url else "strandops-festive-orders",
            "approximate_messages_visible": None,
            "approximate_messages_not_visible": None,
            "dlq_count": None,
        }
        if not self.queue_url:
            reasons.append("AWS_SQS_QUEUE_URL not configured")
        else:
            try:
                attrs = self.sqs.get_queue_attributes(
                    QueueUrl=self.queue_url,
                    AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
                ).get("Attributes", {})
                sqs_data["approximate_messages_visible"] = int(attrs["ApproximateNumberOfMessages"]) if "ApproximateNumberOfMessages" in attrs else None
                sqs_data["approximate_messages_not_visible"] = int(attrs["ApproximateNumberOfMessagesNotVisible"]) if "ApproximateNumberOfMessagesNotVisible" in attrs else None
            except Exception as exc:
                reasons.append(f"SQS attributes error: {type(exc).__name__}")

        if self.dlq_url:
            try:
                dattrs = self.sqs.get_queue_attributes(
                    QueueUrl=self.dlq_url,
                    AttributeNames=["ApproximateNumberOfMessages"],
                ).get("Attributes", {})
                sqs_data["dlq_count"] = int(dattrs["ApproximateNumberOfMessages"]) if "ApproximateNumberOfMessages" in dattrs else None
            except Exception as exc:
                reasons.append(f"DLQ attributes error: {type(exc).__name__}")

        # 3. CloudWatch metrics + Alarm
        cw_data: Dict[str, Any] = {
            "orders_processed_5m": None,
            "order_errors_5m": None,
            "error_rate_pct": None,
            "p50_latency_ms": None,
            "p95_latency_ms": None,
            "p99_latency_ms": None,
            "latency_avg_ms": None,
            "latency_max_ms": None,
            "metric_timestamp": None,
            "fresh": False,
        }
        try:
            mres = self.cw.get_metric_data(
                MetricDataQueries=[
                    {
                        "Id": "proc",
                        "MetricStat": {
                            "Metric": {
                                "Namespace": "StrandsOps/FestiveOrders",
                                "MetricName": "OrdersProcessed",
                                "Dimensions": [{"Name": "Service", "Value": self.service}],
                            },
                            "Period": 60,
                            "Stat": "Sum",
                        },
                    },
                    {
                        "Id": "errs",
                        "MetricStat": {
                            "Metric": {
                                "Namespace": "StrandsOps/FestiveOrders",
                                "MetricName": "OrderProcessingErrors",
                                "Dimensions": [{"Name": "Service", "Value": self.service}],
                            },
                            "Period": 60,
                            "Stat": "Sum",
                        },
                    },
                    {
                        "Id": "lat_p50",
                        "MetricStat": {
                            "Metric": {
                                "Namespace": "StrandsOps/FestiveOrders",
                                "MetricName": "ProcessingLatencyMs",
                                "Dimensions": [{"Name": "Service", "Value": self.service}],
                            },
                            "Period": 60,
                            "Stat": "p50",
                        },
                    },
                    {
                        "Id": "lat_p95",
                        "MetricStat": {
                            "Metric": {
                                "Namespace": "StrandsOps/FestiveOrders",
                                "MetricName": "ProcessingLatencyMs",
                                "Dimensions": [{"Name": "Service", "Value": self.service}],
                            },
                            "Period": 60,
                            "Stat": "p95",
                        },
                    },
                    {
                        "Id": "lat_p99",
                        "MetricStat": {
                            "Metric": {
                                "Namespace": "StrandsOps/FestiveOrders",
                                "MetricName": "ProcessingLatencyMs",
                                "Dimensions": [{"Name": "Service", "Value": self.service}],
                            },
                            "Period": 60,
                            "Stat": "p99",
                        },
                    },
                    {
                        "Id": "lat_avg",
                        "MetricStat": {
                            "Metric": {
                                "Namespace": "StrandsOps/FestiveOrders",
                                "MetricName": "ProcessingLatencyMs",
                                "Dimensions": [{"Name": "Service", "Value": self.service}],
                            },
                            "Period": 60,
                            "Stat": "Average",
                        },
                    },
                    {
                        "Id": "lat_max",
                        "MetricStat": {
                            "Metric": {
                                "Namespace": "StrandsOps/FestiveOrders",
                                "MetricName": "ProcessingLatencyMs",
                                "Dimensions": [{"Name": "Service", "Value": self.service}],
                            },
                            "Period": 60,
                            "Stat": "Maximum",
                        },
                    },
                ],
                StartTime=now - timedelta(minutes=5),
                EndTime=now,
                ScanBy="TimestampDescending",
            )
            by_id = {r["Id"]: r for r in mres.get("MetricDataResults", [])}
            p_vals = by_id.get("proc", {}).get("Values", [])
            p_tss = by_id.get("proc", {}).get("Timestamps", [])
            e_vals = by_id.get("errs", {}).get("Values", [])
            e_tss = by_id.get("errs", {}).get("Timestamps", [])
            l_p50_vals = by_id.get("lat_p50", {}).get("Values", [])
            l_p95_vals = by_id.get("lat_p95", {}).get("Values", [])
            l_p99_vals = by_id.get("lat_p99", {}).get("Values", [])
            l_avg_vals = by_id.get("lat_avg", {}).get("Values", [])
            l_max_vals = by_id.get("lat_max", {}).get("Values", [])
            latest_ts = None
            for r in mres.get("MetricDataResults", []):
                tss = r.get("Timestamps", [])
                if tss and isinstance(tss[0], datetime):
                    ts = tss[0] if tss[0].tzinfo else tss[0].replace(tzinfo=timezone.utc)
                    if latest_ts is None or ts > latest_ts:
                        latest_ts = ts
            proc_sum = int(sum(p_vals)) if p_vals else None
            err_sum = int(sum(e_vals)) if e_vals else None
            err_rate = None
            if p_vals or e_vals:
                raw_p_ts = p_tss[0] if p_tss else None
                raw_e_ts = e_tss[0] if e_tss else None
                lp_ts = (raw_p_ts if raw_p_ts.tzinfo else raw_p_ts.replace(tzinfo=timezone.utc)) if isinstance(raw_p_ts, datetime) else None
                le_ts = (raw_e_ts if raw_e_ts.tzinfo else raw_e_ts.replace(tzinfo=timezone.utc)) if isinstance(raw_e_ts, datetime) else None
                if lp_ts and le_ts:
                    if abs((lp_ts - le_ts).total_seconds()) < 60:
                        p_cur, e_cur = float(p_vals[0]), float(e_vals[0])
                    elif lp_ts > le_ts:
                        p_cur, e_cur = float(p_vals[0]), 0.0
                    else:
                        p_cur, e_cur = 0.0, float(e_vals[0])
                else:
                    p_cur = float(p_vals[0]) if p_vals else 0.0
                    e_cur = float(e_vals[0]) if e_vals else 0.0
                cur_total = p_cur + e_cur
                err_rate = round((e_cur / cur_total) * 100.0, 2) if cur_total > 0 else None
            fresh = bool(latest_ts and (now - latest_ts).total_seconds() <= 300)
            cw_data = {
                "orders_processed_5m": proc_sum,
                "order_errors_5m": err_sum,
                "error_rate_pct": err_rate,
                "p50_latency_ms": round(float(l_p50_vals[0]), 2) if l_p50_vals else None,
                "p95_latency_ms": round(float(l_p95_vals[0]), 2) if l_p95_vals else None,
                "p99_latency_ms": round(float(l_p99_vals[0]), 2) if l_p99_vals else None,
                "latency_avg_ms": round(float(l_avg_vals[0]), 2) if l_avg_vals else None,
                "latency_max_ms": round(float(l_max_vals[0]), 2) if l_max_vals else None,
                "metric_timestamp": latest_ts.isoformat() if latest_ts else None,
                "fresh": fresh,
            }
        except Exception as exc:
            reasons.append(f"CloudWatch metrics error: {type(exc).__name__}")

        alarm_data = {"alarm_name": self.alarm_name, "state": "UNAVAILABLE", "state_reason": ""}
        try:
            alarm_names = [self.alarm_name]
            if self.error_alarm_name and self.error_alarm_name not in alarm_names:
                alarm_names.append(self.error_alarm_name)
            ares = self.cw.describe_alarms(AlarmNames=alarm_names)
            alarms = ares.get("MetricAlarms", [])
            if alarms:
                active_alarm = next((a for a in alarms if a.get("StateValue") == "ALARM"), alarms[0])
                alarm_data = {
                    "alarm_name": active_alarm.get("AlarmName", self.alarm_name),
                    "state": active_alarm.get("StateValue", "UNKNOWN"),
                    "state_reason": _sanitize_text(active_alarm.get("StateReason", ""), max_len=240),
                }
        except Exception as exc:
            reasons.append(f"CloudWatch alarm error: {type(exc).__name__}")

        # 4. DynamoDB orders business metrics (paginated, unique orders, run-scoped when items exist)
        orders_data: Optional[Dict[str, Any]] = None
        try:
            otable = self.ddb.Table(self.orders_table_name)
            counts = {}
            all_items: List[Dict[str, Any]] = []
            items_returned = False
            for st in ("PENDING", "COMPLETED", "FAILED"):
                cnt, st_items = self._paginate_query(
                    otable,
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
                # Filter out synthetic canary probes and scope to latest non-canary run_id when available
                non_canary = [
                    it for it in all_items
                    if not it.get("is_canary")
                    and not str(it.get("order_id") or "").startswith("CANARY-")
                    and not str(it.get("run_id") or "").startswith("canary")
                ]
                run_candidates = [it for it in non_canary if it.get("run_id")]
                active_run_id = None
                if run_candidates:
                    latest_item = max(
                        run_candidates,
                        key=lambda it: str(it.get("updated_at") or it.get("created_at") or ""),
                    )
                    active_run_id = str(latest_item.get("run_id"))
                    scoped_items = [it for it in non_canary if str(it.get("run_id") or "") == active_run_id]
                else:
                    scoped_items = non_canary

                by_order: Dict[str, Dict[str, Any]] = {}
                for idx, it in enumerate(scoped_items):
                    oid = str(it.get("order_id") or f"anon-{idx}")
                    by_order[oid] = it

                u_counts = {"PENDING": 0, "COMPLETED": 0, "FAILED": 0}
                delayed_inr = 0.0
                for it in by_order.values():
                    st_val = str(it.get("status") or "PENDING").upper()
                    if st_val in u_counts:
                        u_counts[st_val] += 1
                    if st_val == "PENDING":
                        delayed_inr += float(it.get("amount_inr", 0) or 0)
                total_orders = u_counts["PENDING"] + u_counts["COMPLETED"] + u_counts["FAILED"]
                orders_data = {
                    "scope": "run" if active_run_id else "unique",
                    "run_id": active_run_id,
                    "pending": u_counts["PENDING"],
                    "completed": u_counts["COMPLETED"],
                    "failed": u_counts["FAILED"],
                    "total": total_orders,
                    "delayed_value_inr": round(delayed_inr, 2),
                    "completion_rate_pct": round((u_counts["COMPLETED"] / total_orders) * 100.0, 2) if total_orders > 0 else None,
                }
            else:
                delayed_inr = 0.0
                if counts["PENDING"] > 0:
                    _, p_items = self._paginate_query(
                        otable,
                        IndexName="status-index",
                        KeyConditionExpression=Key("status").eq("PENDING"),
                        ProjectionExpression="order_id, amount_inr",
                    )
                    seen_pending: Dict[str, float] = {}
                    for idx, item in enumerate(p_items):
                        oid = str(item.get("order_id") or f"anon-{idx}")
                        if oid not in seen_pending:
                            seen_pending[oid] = float(item.get("amount_inr", 0) or 0)
                    delayed_inr = sum(seen_pending.values())
                total_orders = counts["PENDING"] + counts["COMPLETED"] + counts["FAILED"]
                orders_data = {
                    "pending": counts["PENDING"],
                    "completed": counts["COMPLETED"],
                    "failed": counts["FAILED"],
                    "total": total_orders,
                    "delayed_value_inr": round(delayed_inr, 2),
                    "completion_rate_pct": round((counts["COMPLETED"] / total_orders) * 100.0, 2) if total_orders > 0 else None,
                }
        except Exception as exc:
            reasons.append(f"DynamoDB orders error: {type(exc).__name__}")

        # 5. Agent heartbeat & recent incidents (sanitized)
        heartbeat = self._sanitize_heartbeat(
            self._get_item(
                self.incidents_table_name,
                {"incident_id": "SYSTEM#HEARTBEAT", "item_type": "AGENT"},
            )
        )
        incidents: List[Dict[str, Any]] = []
        active_incident_detail: Optional[Dict[str, Any]] = None
        try:
            incidents = self.list_incidents(limit=10)
            if incidents:
                active_incident_detail = self.get_incident_detail(incidents[0]["incident_id"])
        except Exception as exc:
            reasons.append(f"DynamoDB incidents error: {type(exc).__name__}")

        if ecs_data["status"] == "unavailable" and sqs_data["approximate_messages_visible"] is None:
            data_quality = "unavailable"
        elif ecs_data["status"] != "ok" or sqs_data["approximate_messages_visible"] is None or not cw_data["fresh"]:
            data_quality = "stale"
        else:
            data_quality = "fresh"

        return {
            "source": "aws-live",
            "read_only": True,
            "timestamp": now.isoformat(),
            "data_quality": data_quality,
            "reasons": [_sanitize_text(r, max_len=240) for r in reasons],
            "cluster": self.cluster,
            "service": self.service,
            "ecs": ecs_data,
            "sqs": sqs_data,
            "metrics": cw_data,
            "alarm": alarm_data,
            "orders": orders_data,
            "agent_heartbeat": heartbeat,
            "latest_incident": active_incident_detail,
            "recent_incidents": incidents,
        }


def _extract_route(event: Dict[str, Any]) -> tuple[str, str, Dict[str, str], Optional[str]]:
    rc = event.get("requestContext") or {}
    http = rc.get("http") or {}
    method = str(http.get("method") or event.get("httpMethod") or "GET").upper()
    path = str(event.get("rawPath") or event.get("path") or "/")
    headers = {str(k).lower(): str(v) for k, v in (event.get("headers") or {}).items()}
    qs = event.get("queryStringParameters") or {}
    return method, path, qs, headers.get("origin")


def lambda_handler(
    event: Dict[str, Any],
    context: Any = None,
    service: Optional[ReadOnlyDashboardService] = None,
) -> Dict[str, Any]:
    raw_event = event or {}
    method, path, qs, origin = _extract_route(raw_event)
    if method == "OPTIONS":
        return _response(200, {"ok": True}, origin)
    if method != "GET":
        return _response(
            405,
            {"error": "MethodNotAllowed", "message": "This StrandsOps API is strictly read-only (GET only)."},
            origin,
        )
    if len(path) > MAX_PATH_LENGTH:
        return _response(400, {"error": "BadRequest", "message": "Request path exceeds maximum length."}, origin)
    if raw_event.get("body"):
        return _response(400, {"error": "BadRequest", "message": "GET requests must not include a body."}, origin)
    if isinstance(qs, dict):
        if len(qs) > MAX_QUERY_PARAMS or any(len(str(k)) > 64 or len(str(v)) > MAX_QUERY_VALUE_LENGTH for k, v in qs.items()):
            return _response(400, {"error": "BadRequest", "message": "Query parameters exceed allowed bounds."}, origin)

    svc = service or ReadOnlyDashboardService()
    norm_path = "/" + path.strip("/") if path != "/" else "/"

    try:
        if norm_path == "/health":
            return _response(200, svc.get_health(), origin)

        if norm_path == "/dashboard":
            return _response(200, svc.get_dashboard(), origin)

        if norm_path == "/incidents":
            try:
                limit = int(qs.get("limit", "20"))
            except (TypeError, ValueError):
                limit = 20
            incidents = svc.list_incidents(limit=limit)
            return _response(
                200,
                {"read_only": True, "timestamp": _utc_now().isoformat(), "count": len(incidents), "incidents": incidents},
                origin,
            )

        if norm_path.startswith("/incidents/"):
            parts = [p for p in norm_path.split("/") if p]
            if len(parts) == 2 and parts[0] == "incidents":
                inc = svc.get_incident_detail(parts[1])
                if not inc:
                    return _response(404, {"error": "NotFound", "message": "Incident not found"}, origin)
                return _response(200, {"read_only": True, "incident": inc}, origin)
            if len(parts) == 3 and parts[0] == "incidents" and parts[2] == "postmortem":
                inc = svc.get_incident_detail(parts[1])
                if not inc:
                    return _response(404, {"error": "NotFound", "message": "Incident not found"}, origin)
                pm = inc.get("postmortem_markdown")
                if not pm:
                    return _response(
                        404,
                        {"error": "PostmortemUnavailable", "message": "Postmortem not generated yet"},
                        origin,
                    )
                return _response(
                    200,
                    {
                        "read_only": True,
                        "incident_id": parts[1],
                        "status": inc.get("status"),
                        "markdown_report": _sanitize_text(pm, max_len=12000),
                    },
                    origin,
                )

        return _response(404, {"error": "NotFound", "message": "Route not found"}, origin)
    except Exception as exc:
        return _response(
            503,
            {
                "error": "AWSBackendUnavailable",
                "read_only": True,
                "timestamp": _utc_now().isoformat(),
                "message": f"Read-only AWS query failed: {type(exc).__name__}",
            },
            origin,
        )
