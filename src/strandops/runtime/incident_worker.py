"""Long-running Autonomous StrandsOps Agent Worker for ECS Fargate.

Polls the `strandops-incidents` SQS queue fed directly by EventBridge
CloudWatch Alarm state-change events, coordinates distributed locking &
idempotency in DynamoDB, runs `create_sre_agent()`, persists timeline events
and postmortems, and refreshes heartbeat + live telemetry snapshots.
"""
from __future__ import annotations

import json
import os
import signal
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Optional

import boto3
from botocore.config import Config

from strandops.agent import create_sre_agent
from strandops.runtime.incident_store import IncidentStore
from strandops.safety_policy import safety_policy
from strandops.simulator.provider import get_cloud_provider
from strandops.sla import max_error_rate_pct


def parse_incident_event(raw_body: str) -> Dict[str, Any]:
    """Normalize an EventBridge CloudWatch Alarm event or manual trigger payload."""
    payload = json.loads(raw_body)
    if not isinstance(payload, dict):
        raise ValueError("Incident SQS message body must be a JSON object")

    # EventBridge CloudWatch Alarm State Change format
    if payload.get("source") == "aws.cloudwatch" and isinstance(payload.get("detail"), dict):
        detail = payload["detail"]
        alarm_name = detail.get("alarmName", "strandops-order-backlog")
        state = detail.get("state", {})
        state_val = state.get("value", "ALARM")
        reason = state.get("reason", "CloudWatch Alarm triggered")
        change_time = state.get("timestamp") or payload.get("time") or datetime.now(timezone.utc).isoformat()
        event_id = payload.get("id") or f"{alarm_name}:{state_val}:{change_time}"
        return {
            "alarm_name": alarm_name,
            "state": state_val,
            "reason": reason,
            "trigger_source": "eventbridge-cloudwatch-alarm",
            "detected_at": change_time,
            "idempotency_key": f"{alarm_name}:{state_val}:{change_time[:16]}",
            "event_id": event_id,
            "prompt": (
                f"CloudWatch alarm '{alarm_name}' entered state '{state_val}' ({reason}). "
                "Investigate live AWS telemetry, error logs, queue health, and ECS deployment history. "
                "Check blast radius, execute a bounded remediation if safe, verify recovery across 3 soak "
                "checkpoints including a synthetic canary order, and generate an incident postmortem."
            ),
        }

    # Manual / developer trigger payload
    alarm_name = payload.get("alarm_name", "manual-trigger")
    reason = payload.get("reason", "Manual operator investigation trigger")
    detected_at = payload.get("timestamp") or datetime.now(timezone.utc).isoformat()
    idem = payload.get("idempotency_key") or f"manual:{payload.get('incident_id') or detected_at[:19]}"
    return {
        "alarm_name": alarm_name,
        "state": payload.get("state", "ALARM"),
        "reason": reason,
        "trigger_source": payload.get("trigger_source", "manual-sqs-trigger"),
        "detected_at": detected_at,
        "idempotency_key": idem,
        "event_id": payload.get("incident_id") or idem,
        "prompt": payload.get("prompt") or (
            f"Incident alert ({alarm_name}): {reason}. "
            "Investigate telemetry, error logs, queue health, and ECS deployment history; check blast radius; "
            "execute bounded remediation; verify recovery across 3 soak checks + canary order; and write postmortem."
        ),
    }


def _extract_reply_text(response: Any) -> str:
    if hasattr(response, "message") and hasattr(response.message, "content"):
        parts = []
        for block in response.message.content:
            if hasattr(block, "text"):
                parts.append(str(block.text))
            elif isinstance(block, dict) and "text" in block:
                parts.append(str(block["text"]))
        if parts:
            return "\n".join(parts)
    return str(response)


class IncidentWorker:
    """SQS-driven autonomous SRE agent runtime."""

    def __init__(
        self,
        incidents_queue_url: str,
        store: Optional[IncidentStore] = None,
        sqs_client: Any = None,
        agent_factory: Optional[Callable[[], Any]] = None,
        region_name: Optional[str] = None,
        visibility_timeout: int = 300,
    ) -> None:
        self.incidents_queue_url = incidents_queue_url
        self.region = region_name or os.getenv("AWS_REGION", "us-east-1")
        self.visibility_timeout = visibility_timeout
        self.store = store or IncidentStore(region_name=self.region)
        if sqs_client is not None:
            self.sqs = sqs_client
        else:
            cfg = Config(connect_timeout=5, read_timeout=25, retries={"max_attempts": 2})
            self.sqs = boto3.Session(region_name=self.region).client("sqs", config=cfg)
        self.agent_factory = agent_factory or create_sre_agent
        self.stop_event = threading.Event()
        self._last_snapshot_mono = 0.0

    def _start_visibility_extender(self, receipt_handle: str) -> tuple[threading.Event, threading.Thread]:
        done = threading.Event()
        interval = max(15, self.visibility_timeout // 3)

        def _beat() -> None:
            while not done.wait(timeout=interval):
                if self.stop_event.is_set():
                    break
                try:
                    self.sqs.change_message_visibility(
                        QueueUrl=self.incidents_queue_url,
                        ReceiptHandle=receipt_handle,
                        VisibilityTimeout=self.visibility_timeout,
                    )
                except Exception:
                    break

        t = threading.Thread(target=_beat, daemon=True)
        t.start()
        return done, t

    def refresh_system_state(self, force: bool = False) -> None:
        now_mono = time.monotonic()
        interval = float(os.getenv("SNAPSHOT_INTERVAL_SECONDS", "15"))
        if not force and (now_mono - self._last_snapshot_mono) < interval:
            return
        self._last_snapshot_mono = now_mono
        try:
            self.store.write_heartbeat(status="ONLINE", details="Polling strandops-incidents")
        except Exception:
            pass
        try:
            provider = get_cloud_provider()
            if hasattr(provider, "live_telemetry_snapshot"):
                snap = provider.live_telemetry_snapshot()
                self.store.write_dashboard_snapshot(snap)
        except Exception:
            pass

    def handle_message(self, message: Dict[str, Any]) -> Dict[str, Any]:
        receipt_handle = message.get("ReceiptHandle", "")
        hb_done, hb_thread = self._start_visibility_extender(receipt_handle)
        incident_id = f"INC-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:4].upper()}"
        lock_acquired = False
        incident_created = False

        try:
            event = parse_incident_event(message.get("Body", "{}"))
            if str(event.get("state", "ALARM")).upper() != "ALARM":
                if receipt_handle:
                    self.sqs.delete_message(QueueUrl=self.incidents_queue_url, ReceiptHandle=receipt_handle)
                return {"status": "ignored_non_alarm", "state": event.get("state")}

            lock_acquired = self.store.acquire_incident_lock(incident_id, ttl_seconds=self.visibility_timeout)
            if not lock_acquired:
                if receipt_handle:
                    try:
                        self.sqs.change_message_visibility(
                            QueueUrl=self.incidents_queue_url,
                            ReceiptHandle=receipt_handle,
                            VisibilityTimeout=30,
                        )
                    except Exception:
                        pass
                return {"status": "locked_by_active_incident", "incident_id": incident_id}

            is_new = self.store.check_and_record_idempotency(
                idempotency_key=event["idempotency_key"],
                incident_id=incident_id,
                ttl_seconds=int(os.getenv("INCIDENT_DEDUPE_TTL_SECONDS", "180")),
            )
            if not is_new:
                if receipt_handle:
                    self.sqs.delete_message(QueueUrl=self.incidents_queue_url, ReceiptHandle=receipt_handle)
                return {"status": "deduplicated", "idempotency_key": event["idempotency_key"]}

            safety_policy.set_incident_lock(incident_id)
            safety_policy.clear_audit_log()
            safety_policy.clear_evidence()

            started_mono = time.monotonic()
            self.store.create_incident(
                incident_id=incident_id,
                title=f"Festive Order Alert — {event['alarm_name']}",
                severity="SEV1",
                alarm_name=event["alarm_name"],
                trigger_source=event["trigger_source"],
                idempotency_key=event["idempotency_key"],
                affected_services=[os.getenv("AWS_ECS_SERVICE", "festive-order-worker")],
                detected_at=event["detected_at"],
            )
            incident_created = True
            self.store.append_event(
                incident_id,
                step="DETECT",
                title="Alarm received via EventBridge -> SQS",
                details=f"{event['alarm_name']} ({event['reason']})",
                status="ALERT",
            )
            self.store.write_heartbeat(status="INVESTIGATING", active_incident_id=incident_id)

            agent = self.agent_factory()
            self.store.append_event(
                incident_id,
                step="DIAGNOSE",
                title="Invoking Strands Agent + Amazon Bedrock",
                details="Inspecting CloudWatch metrics, logs, SQS backlog, and ECS deployment history.",
                status="RUNNING",
            )
            response = agent(event["prompt"])
            reply_text = _extract_reply_text(response)
            postmortem_md = safety_policy.get_last_postmortem() or reply_text

            audit_entries = safety_policy.get_audit_log()
            for entry in audit_entries:
                self.store.append_event(
                    incident_id,
                    step="SAFETY_CHECK",
                    title=f"Policy {entry['status'].upper()}: {entry['action']} -> {entry['target']}",
                    details=f"[{entry['rule']}] {entry['reason']}",
                    status="BLOCKED" if not entry.get("allowed") else "APPROVED",
                    metadata=entry,
                )

            # Re-check live cluster status objectively after agent finishes
            provider = get_cloud_provider()
            post_snap = provider.live_telemetry_snapshot() if hasattr(provider, "live_telemetry_snapshot") else {}
            ecs_info = post_snap.get("ecs") or {}
            metrics = post_snap.get("metrics") or {}
            err_pct = metrics.get("error_rate_pct")
            sla_err = max_error_rate_pct()
            known_good_ok = ecs_info.get("matches_known_good") is not False
            rollout_ok = not bool(ecs_info.get("deployment_in_progress"))
            final_ok = (
                post_snap.get("data_quality") == "fresh"
                and ecs_info.get("status") == "ok"
                and ecs_info.get("running_count") == ecs_info.get("desired_count")
                and rollout_ok
                and known_good_ok
                and (err_pct is not None and err_pct <= sla_err)
            )
            final_status = "RESOLVED" if final_ok else "ESCALATED"
            mttr_sec = time.monotonic() - started_mono

            self.store.append_event(
                incident_id,
                step="VERIFY",
                title=f"Investigation complete ({final_status})",
                details=reply_text[:1500],
                status="SUCCESS" if final_ok else "WARN",
            )

            self.store.finalize_incident(
                incident_id=incident_id,
                status=final_status,
                root_cause=reply_text[:1500],
                remediation_summary=reply_text[:500],
                safety_checks=audit_entries,
                verification={
                    "data_quality": post_snap.get("data_quality"),
                    "ecs": ecs_info,
                    "sqs": post_snap.get("sqs"),
                    "orders": post_snap.get("orders"),
                },
                postmortem_markdown=postmortem_md,
                mttr_seconds=mttr_sec,
            )

            if post_snap:
                self.store.write_dashboard_snapshot(post_snap)

            if receipt_handle:
                self.sqs.delete_message(QueueUrl=self.incidents_queue_url, ReceiptHandle=receipt_handle)

            return {"status": final_status, "incident_id": incident_id, "mttr_seconds": round(mttr_sec, 2)}

        except Exception as exc:
            err_msg = f"{type(exc).__name__}: {exc}"
            try:
                self.store.append_event(
                    incident_id,
                    step="ERROR",
                    title="Agent worker execution error",
                    details=err_msg,
                    status="ERROR",
                )
            except Exception:
                pass
            if incident_created:
                try:
                    self.store.finalize_incident(
                        incident_id=incident_id,
                        status="ESCALATED",
                        root_cause=f"Agent execution failed: {err_msg}",
                        remediation_summary="Escalated due to agent runtime exception.",
                        safety_checks=safety_policy.get_audit_log(),
                    )
                except Exception:
                    pass
            return {"status": "error", "incident_id": incident_id, "error": err_msg}
        finally:
            safety_policy.set_incident_lock(None)
            if lock_acquired:
                try:
                    self.store.release_incident_lock(incident_id)
                except Exception:
                    pass
            try:
                self.store.write_heartbeat(status="ONLINE", active_incident_id=None)
            except Exception:
                pass
            hb_done.set()
            hb_thread.join(timeout=1.0)

    def poll_once(self, wait_time_seconds: int = 20) -> int:
        self.refresh_system_state()
        resp = self.sqs.receive_message(
            QueueUrl=self.incidents_queue_url,
            MaxNumberOfMessages=1,
            WaitTimeSeconds=wait_time_seconds,
            VisibilityTimeout=self.visibility_timeout,
        )
        messages = resp.get("Messages", [])
        for msg in messages:
            if self.stop_event.is_set():
                break
            self.handle_message(msg)
        return len(messages)

    def run_forever(self, should_stop: Optional[Callable[[], bool]] = None) -> None:
        self.refresh_system_state(force=True)
        while not self.stop_event.is_set():
            if should_stop and should_stop():
                break
            try:
                self.poll_once(wait_time_seconds=20)
            except Exception:
                self.stop_event.wait(timeout=3.0)


def main() -> int:
    queue_url = os.getenv("AWS_INCIDENTS_QUEUE_URL", "")
    if not queue_url:
        print(json.dumps({"level": "FATAL", "message": "AWS_INCIDENTS_QUEUE_URL is required"}), flush=True)
        return 1

    worker = IncidentWorker(incidents_queue_url=queue_url)

    def _stop(_sig: int, _frame: Any) -> None:
        worker.stop_event.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    worker.run_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
