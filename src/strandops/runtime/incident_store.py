"""DynamoDB Incident, Event, Distributed Lock & Snapshot Store for StrandsOps 2.0."""
from __future__ import annotations

import os
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional

import boto3
from boto3.dynamodb.conditions import Key
from botocore.config import Config
from botocore.exceptions import ClientError


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def to_ddb_safe(value: Any) -> Any:
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {str(k): to_ddb_safe(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [to_ddb_safe(v) for v in value]
    return value


def from_ddb_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, dict):
        return {k: from_ddb_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_ddb_safe(v) for v in value]
    return value


class IncidentStore:
    """Manages incident lifecycle, timeline events, locks, heartbeats, and snapshots in DynamoDB."""

    LOCK_PK = "LOCK#ACTIVE_INCIDENT"
    LOCK_SK = "LOCK"
    HEARTBEAT_PK = "SYSTEM#HEARTBEAT"
    HEARTBEAT_SK = "AGENT"
    SNAPSHOT_PK = "SYSTEM#DASHBOARD"
    SNAPSHOT_SK = "SNAPSHOT"

    def __init__(
        self,
        table_name: Optional[str] = None,
        region_name: Optional[str] = None,
        dynamodb_resource: Any = None,
    ) -> None:
        self.table_name = table_name or os.getenv("AWS_INCIDENTS_TABLE", "strandops-incidents")
        self.region = region_name or os.getenv("AWS_REGION", "us-east-1")
        if dynamodb_resource is not None:
            ddb = dynamodb_resource
        else:
            cfg = Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 2})
            ddb = boto3.Session(region_name=self.region).resource("dynamodb", config=cfg)
        self.table = ddb.Table(self.table_name)

    def check_and_record_idempotency(
        self,
        idempotency_key: str,
        incident_id: str,
        ttl_seconds: int = 300,
        allow_in_progress_takeover: bool = False,
    ) -> bool:
        """Return True if this key is new (or an abandoned IN_PROGRESS attempt when takeover is enabled)."""
        now_epoch = int(time.time())
        pk = f"IDEMPOTENCY#{idempotency_key}"
        expr_values: Dict[str, Any] = {":now": now_epoch}
        put_kwargs: Dict[str, Any] = {
            "Item": {
                "incident_id": pk,
                "item_type": "DEDUPE",
                "linked_incident_id": incident_id,
                "status": "IN_PROGRESS",
                "created_epoch": now_epoch,
                "expires_at": now_epoch + ttl_seconds,
                "created_at": _utc_now_iso(),
            },
        }
        if allow_in_progress_takeover:
            expr_values[":in_progress"] = "IN_PROGRESS"
            put_kwargs["ConditionExpression"] = (
                "attribute_not_exists(incident_id) OR expires_at < :now OR #st = :in_progress"
            )
            put_kwargs["ExpressionAttributeNames"] = {"#st": "status"}
        else:
            put_kwargs["ConditionExpression"] = "attribute_not_exists(incident_id) OR expires_at < :now"
        put_kwargs["ExpressionAttributeValues"] = expr_values
        try:
            self.table.put_item(**put_kwargs)
            return True
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return False
            raise

    def mark_idempotency_resolved(self, idempotency_key: str, incident_id: str, ttl_seconds: int = 300) -> None:
        """Mark idempotency key RESOLVED so subsequent duplicate alarms within TTL are suppressed."""
        now_epoch = int(time.time())
        pk = f"IDEMPOTENCY#{idempotency_key}"
        try:
            self.table.update_item(
                Key={"incident_id": pk, "item_type": "DEDUPE"},
                UpdateExpression="SET #st = :resolved, expires_at = :new_exp, resolved_at = :now",
                ConditionExpression="attribute_exists(incident_id) AND linked_incident_id = :inc",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={
                    ":resolved": "RESOLVED",
                    ":new_exp": now_epoch + ttl_seconds,
                    ":now": _utc_now_iso(),
                    ":inc": incident_id,
                },
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise

    def release_incomplete_idempotency(self, idempotency_key: str, incident_id: str) -> None:
        """Release IN_PROGRESS idempotency key when remediation crashes or is terminated before completing."""
        pk = f"IDEMPOTENCY#{idempotency_key}"
        try:
            self.table.delete_item(
                Key={"incident_id": pk, "item_type": "DEDUPE"},
                ConditionExpression="linked_incident_id = :inc AND (attribute_not_exists(#st) OR #st <> :resolved)",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={":inc": incident_id, ":resolved": "RESOLVED"},
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise

    def acquire_incident_lock(self, incident_id: str, ttl_seconds: int = 300) -> bool:
        """Acquire global active-incident lock using conditional PutItem."""
        now_epoch = int(time.time())
        try:
            self.table.put_item(
                Item={
                    "incident_id": self.LOCK_PK,
                    "item_type": self.LOCK_SK,
                    "owner_incident_id": incident_id,
                    "acquired_at": _utc_now_iso(),
                    "expires_at": now_epoch + ttl_seconds,
                },
                ConditionExpression="attribute_not_exists(incident_id) OR expires_at < :now OR owner_incident_id = :owner",
                ExpressionAttributeValues={":now": now_epoch, ":owner": incident_id},
            )
            return True
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return False
            raise

    def renew_incident_lock(self, incident_id: str, ttl_seconds: int = 300) -> bool:
        """Renew the global active-incident lock only if this incident still owns it and it has not expired."""
        now_epoch = int(time.time())
        try:
            self.table.update_item(
                Key={"incident_id": self.LOCK_PK, "item_type": self.LOCK_SK},
                UpdateExpression="SET expires_at = :new_exp, renewed_at = :renewed_at",
                ConditionExpression=(
                    "attribute_exists(incident_id) AND owner_incident_id = :owner AND expires_at >= :now"
                ),
                ExpressionAttributeValues={
                    ":new_exp": now_epoch + ttl_seconds,
                    ":renewed_at": _utc_now_iso(),
                    ":owner": incident_id,
                    ":now": now_epoch,
                },
            )
            return True
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return False
            raise

    def validate_incident_lock_ownership(self, incident_id: str) -> bool:
        """Verify via consistent read that incident_id currently holds an unexpired lock."""
        now_epoch = int(time.time())
        resp = self.table.get_item(
            Key={"incident_id": self.LOCK_PK, "item_type": self.LOCK_SK},
            ConsistentRead=True,
        )
        item = resp.get("Item")
        if not isinstance(item, dict):
            return False
        if item.get("owner_incident_id") != incident_id:
            return False
        try:
            expires_at = int(item.get("expires_at", 0))
        except (TypeError, ValueError):
            return False
        return expires_at >= now_epoch

    def release_incident_lock(self, incident_id: str) -> None:
        try:
            self.table.delete_item(
                Key={"incident_id": self.LOCK_PK, "item_type": self.LOCK_SK},
                ConditionExpression="owner_incident_id = :owner",
                ExpressionAttributeValues={":owner": incident_id},
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise

    def create_incident(
        self,
        incident_id: str,
        title: str,
        severity: str,
        alarm_name: str,
        trigger_source: str,
        idempotency_key: str,
        affected_services: List[str],
        detected_at: Optional[str] = None,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        item = {
            "incident_id": incident_id,
            "item_type": "METADATA",
            "record_kind": "INCIDENT",
            "title": title,
            "severity": severity,
            "status": "OPEN",
            "alarm_name": alarm_name,
            "trigger_source": trigger_source,
            "idempotency_key": idempotency_key,
            "affected_services": affected_services,
            "detected_at": detected_at or now,
            "updated_at": now,
            "safety_checks": [],
            "remediation_actions": [],
        }
        self.table.put_item(Item=to_ddb_safe(item))
        return item

    def append_event(
        self,
        incident_id: str,
        step: str,
        title: str,
        details: str,
        status: str = "INFO",
        metadata: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        now = _utc_now_iso()
        event_sk = f"EVENT#{now}#{int(time.monotonic() * 1000) % 100000:05d}"
        item = {
            "incident_id": incident_id,
            "item_type": event_sk,
            "record_kind": "EVENT",
            "step": step,
            "title": title,
            "details": details[:2000],
            "status": status,
            "timestamp": now,
            "metadata": metadata or {},
        }
        self.table.put_item(Item=to_ddb_safe(item))
        return item

    def finalize_incident(
        self,
        incident_id: str,
        status: str,
        root_cause: str,
        remediation_summary: str,
        safety_checks: List[Dict[str, Any]],
        verification: Optional[Dict[str, Any]] = None,
        postmortem_markdown: Optional[str] = None,
        mttr_seconds: Optional[float] = None,
    ) -> None:
        now = _utc_now_iso()
        update_expr = (
            "SET #st = :status, root_cause = :rca, remediation_summary = :rem, "
            "safety_checks = :sc, updated_at = :now"
        )
        names = {"#st": "status"}
        values: Dict[str, Any] = {
            ":status": status,
            ":rca": root_cause,
            ":rem": remediation_summary,
            ":sc": to_ddb_safe(safety_checks),
            ":now": now,
        }
        if status == "RESOLVED":
            update_expr += ", resolved_at = :now"
        if verification is not None:
            update_expr += ", verification = :ver"
            values[":ver"] = to_ddb_safe(verification)
        if postmortem_markdown is not None:
            update_expr += ", postmortem_markdown = :pm"
            values[":pm"] = postmortem_markdown
        if mttr_seconds is not None:
            update_expr += ", mttr_seconds = :mttr"
            values[":mttr"] = Decimal(str(round(mttr_seconds, 2)))

        self.table.update_item(
            Key={"incident_id": incident_id, "item_type": "METADATA"},
            UpdateExpression=update_expr,
            ExpressionAttributeNames=names,
            ExpressionAttributeValues=values,
        )

    def write_heartbeat(self, status: str, active_incident_id: Optional[str] = None, details: str = "") -> None:
        self.table.put_item(
            Item=to_ddb_safe({
                "incident_id": self.HEARTBEAT_PK,
                "item_type": self.HEARTBEAT_SK,
                "record_kind": "HEARTBEAT",
                "status": status,
                "active_incident_id": active_incident_id,
                "details": details,
                "timestamp": _utc_now_iso(),
            })
        )

    def write_dashboard_snapshot(self, snapshot: Dict[str, Any]) -> None:
        self.table.put_item(
            Item=to_ddb_safe({
                "incident_id": self.SNAPSHOT_PK,
                "item_type": self.SNAPSHOT_SK,
                "record_kind": "SNAPSHOT",
                "updated_at": _utc_now_iso(),
                "snapshot": snapshot,
            })
        )

    def get_incident(self, incident_id: str) -> Optional[Dict[str, Any]]:
        raw_items: List[Dict[str, Any]] = []
        kwargs: Dict[str, Any] = {"KeyConditionExpression": Key("incident_id").eq(incident_id)}
        while True:
            resp = self.table.query(**kwargs)
            if not isinstance(resp, dict):
                break
            raw_items.extend(resp.get("Items", []))
            last_key = resp.get("LastEvaluatedKey")
            if not isinstance(last_key, dict) or not last_key:
                break
            kwargs["ExclusiveStartKey"] = last_key

        items = [from_ddb_safe(i) for i in raw_items]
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
        return meta

    def list_incidents(self, limit: int = 20) -> List[Dict[str, Any]]:
        raw_items: List[Dict[str, Any]] = []
        kwargs: Dict[str, Any] = {
            "FilterExpression": "item_type = :meta",
            "ExpressionAttributeValues": {":meta": "METADATA"},
        }
        while True:
            resp = self.table.scan(**kwargs)
            if not isinstance(resp, dict):
                break
            for item in resp.get("Items", []):
                iid = str(item.get("incident_id", ""))
                if iid.startswith(("SYSTEM#", "LOCK#", "IDEMPOTENCY#")):
                    continue
                raw_items.append(item)
            last_key = resp.get("LastEvaluatedKey")
            if not isinstance(last_key, dict) or not last_key:
                break
            kwargs["ExclusiveStartKey"] = last_key

        items = [from_ddb_safe(i) for i in raw_items]
        items.sort(key=lambda x: str(x.get("detected_at", "")), reverse=True)
        return items[:limit]
