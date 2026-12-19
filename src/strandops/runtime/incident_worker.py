"""Long-running Autonomous StrandsOps Agent Worker for ECS Fargate.

Polls the `strandops-incidents` SQS queue fed directly by EventBridge
CloudWatch Alarm state-change events, coordinates distributed locking &
idempotency in DynamoDB, runs `create_sre_agent()`, persists timeline events
and postmortems, and refreshes heartbeat + live telemetry snapshots.
"""
from __future__ import annotations

import json
import os
import re
import signal
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

import boto3
from botocore.config import Config

from strandops.agent import create_sre_agent
from strandops.runtime.incident_store import IncidentStore
from strandops.safety_policy import safety_policy
from strandops.simulator.provider import get_cloud_provider
from strandops.sla import max_error_rate_pct

_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")


def _allowed_alarm_names() -> set[str]:
    names = {
        (os.getenv("AWS_ALARM_NAME") or "strandops-order-backlog").strip(),
        (os.getenv("AWS_ERROR_ALARM_NAME") or "strandops-order-errors").strip(),
    }
    extra = os.getenv("STRANDSOPS_ALLOWED_ALARMS", "")
    for item in extra.split(","):
        clean = item.strip()
        if clean:
            names.add(clean)
    return {n for n in names if n}


def _sanitize_event_text(value: Any, max_len: int = 240) -> str:
    cleaned = _CONTROL_CHARS_RE.sub(" ", str(value or "")).strip()
    return cleaned[:max_len]


def _build_canonical_prompt(alarm_name: str, state_val: str, reason: str, trigger_source: str) -> str:
    return (
        f"CloudWatch alarm '{alarm_name}' entered state '{state_val}' via {trigger_source} "
        f"(summary: {reason}). Investigate live AWS telemetry, error logs, queue health, and "
        "ECS deployment history. Check blast radius, execute a bounded remediation (scale_service "
        "or rollback_config only) if safe, verify recovery across 3 soak checkpoints with distinct "
        "post-remediation metric observations, run-scoped order reconciliation, and a mandatory "
        "synthetic canary order, then generate an incident postmortem."
    )


def parse_incident_event(raw_body: str) -> Dict[str, Any]:
    """Validate and normalize an EventBridge CloudWatch Alarm event or manual trigger payload."""
    payload = json.loads(raw_body)
    if not isinstance(payload, dict):
        raise ValueError("Incident SQS message body must be a JSON object")

    allowed_alarms = _allowed_alarm_names()
    expected_region = (os.getenv("AWS_REGION") or "us-east-1").strip()
    expected_account = (os.getenv("AWS_ACCOUNT_ID") or "").replace("-", "").strip()

    # EventBridge CloudWatch Alarm State Change format
    source = payload.get("source")
    if source == "aws.cloudwatch":
        if payload.get("detail-type") != "CloudWatch Alarm State Change":
            raise ValueError("Invalid CloudWatch EventBridge detail-type")
        event_id = str(payload.get("id") or "").strip()
        if not event_id:
            raise ValueError("Missing EventBridge event id on CloudWatch alarm event")

        evt_region = str(payload.get("region") or "").strip()
        if evt_region and evt_region != expected_region:
            raise ValueError(f"Unexpected CloudWatch event region '{evt_region}' (expected '{expected_region}')")

        evt_account = str(payload.get("account") or "").replace("-", "").strip()
        if expected_account and evt_account and evt_account != expected_account:
            raise ValueError("Unexpected CloudWatch event AWS account")

        detail = payload.get("detail")
        if not isinstance(detail, dict):
            raise ValueError("Missing detail object on CloudWatch alarm event")

        alarm_name = str(detail.get("alarmName") or "").strip()
        if not alarm_name or alarm_name not in allowed_alarms:
            raise ValueError(f"Unrecognized or disallowed CloudWatch alarmName '{alarm_name}'")

        state = detail.get("state")
        if not isinstance(state, dict) or not str(state.get("value") or "").strip():
            raise ValueError("Missing detail.state.value on CloudWatch alarm event")
        state_val = str(state["value"]).strip()
        reason = _sanitize_event_text(state.get("reason") or "CloudWatch Alarm triggered")
        change_time = str(
            state.get("timestamp") or payload.get("time") or datetime.now(timezone.utc).isoformat()
        )
        return {
            "alarm_name": alarm_name,
            "state": state_val,
            "reason": reason,
            "trigger_source": "eventbridge-cloudwatch-alarm",
            "detected_at": change_time,
            "idempotency_key": f"{alarm_name}:{state_val}:{change_time[:16]}",
            "event_id": event_id,
            "prompt": _build_canonical_prompt(alarm_name, state_val, reason, "eventbridge-cloudwatch-alarm"),
        }

    if isinstance(source, str) and source.startswith("aws."):
        raise ValueError(f"Unsupported AWS event source '{source}'")

    # Manual / developer trigger payload (never accepts arbitrary prompt overrides)
    alarm_name = str(payload.get("alarm_name") or "").strip()
    if not alarm_name or alarm_name not in allowed_alarms:
        raise ValueError(f"Unrecognized or disallowed manual trigger alarm_name '{alarm_name}'")
    state_val = str(payload.get("state") or "ALARM").strip()
    reason = _sanitize_event_text(payload.get("reason") or "Manual operator investigation trigger")
    detected_at = str(payload.get("timestamp") or datetime.now(timezone.utc).isoformat())
    idem = str(payload.get("idempotency_key") or f"manual:{payload.get('incident_id') or detected_at[:19]}")
    trigger_source = _sanitize_event_text(payload.get("trigger_source") or "manual-sqs-trigger", max_len=64)
    return {
        "alarm_name": alarm_name,
        "state": state_val,
        "reason": reason,
        "trigger_source": trigger_source,
        "detected_at": detected_at,
        "idempotency_key": idem,
        "event_id": str(payload.get("incident_id") or idem),
        "prompt": _build_canonical_prompt(alarm_name, state_val, reason, trigger_source),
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

    def _start_visibility_extender(
        self,
        receipt_handle: str,
        incident_id: Optional[str] = None,
    ) -> tuple[threading.Event, threading.Thread, threading.Event]:
        done = threading.Event()
        lock_lost = threading.Event()
        interval = max(15, self.visibility_timeout // 3)

        def _beat() -> None:
            while not done.wait(timeout=interval):
                if self.stop_event.is_set():
                    break
                try:
                    if receipt_handle:
                        self.sqs.change_message_visibility(
                            QueueUrl=self.incidents_queue_url,
                            ReceiptHandle=receipt_handle,
                            VisibilityTimeout=self.visibility_timeout,
                        )
                    if incident_id and hasattr(self.store, "renew_incident_lock"):
                        if not self.store.renew_incident_lock(incident_id, ttl_seconds=self.visibility_timeout):
                            lock_lost.set()
                            break
                except Exception:
                    if incident_id:
                        lock_lost.set()
                    break

        t = threading.Thread(target=_beat, daemon=True)
        t.start()
        return done, t, lock_lost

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

    @staticmethod
    def _is_structured_verification_resolved(verification: Optional[Dict[str, Any]]) -> tuple[bool, List[str]]:
        """Validate the actual structured recovery verification result before allowing RESOLVED."""
        reasons: List[str] = []
        if not isinstance(verification, dict):
            return False, ["Missing structured verification result from verify_system_recovery"]

        if verification.get("source") != "aws-live":
            reasons.append(f"Unexpected verification source '{verification.get('source')}'")
        if verification.get("all_recovered") is not True:
            reasons.append("Verification all_recovered is not True")
        if verification.get("stability") != "STABLE":
            reasons.append(f"Verification stability is '{verification.get('stability')}' (must be STABLE)")
        ver_total = int(verification.get("verification_checkpoints") or 0)
        ver_passed = int(verification.get("checkpoints_passed") or 0)
        if ver_total < 3:
            reasons.append("Fewer than 3 verification checkpoints executed")
        if ver_passed < ver_total or ver_passed < 3 or int(verification.get("checkpoints_failed") or 0) != 0:
            reasons.append("Not all mandatory recovery checkpoints passed")
        if int(verification.get("distinct_metric_observations") or 0) < 2:
            reasons.append("Insufficient distinct post-remediation metric observations")
        if verification.get("queue_draining") is not True:
            reasons.append("SQS backlog draining was not confirmed")

        canary = verification.get("canary_verification")
        if not isinstance(canary, dict) or canary.get("executed") is not True or canary.get("passed") is not True:
            reasons.append("Mandatory live canary order verification did not execute and pass")

        orders_rec = verification.get("orders_reconciliation")
        if (
            not isinstance(orders_rec, dict)
            or orders_rec.get("reconciled") is not True
            or int(orders_rec.get("pending") or 0) != 0
            or int(orders_rec.get("failed") or 0) != 0
        ):
            reasons.append("Affected order reconciliation did not confirm all orders completed")

        dlq_unrec = verification.get("dlq_unrecovered_count")
        if dlq_unrec not in (0, None):
            reasons.append(f"Unrecovered orders remain in DLQ ({dlq_unrec})")

        return len(reasons) == 0, reasons

    def handle_message(self, message: Dict[str, Any]) -> Dict[str, Any]:
        receipt_handle = message.get("ReceiptHandle", "")
        try:
            event = parse_incident_event(message.get("Body", "{}"))
        except Exception as exc:
            if receipt_handle:
                try:
                    self.sqs.delete_message(QueueUrl=self.incidents_queue_url, ReceiptHandle=receipt_handle)
                except Exception:
                    pass
            return {"status": "rejected_invalid_event", "error": f"{type(exc).__name__}: {exc}"}

        if str(event.get("state", "")).upper() != "ALARM":
            if receipt_handle:
                self.sqs.delete_message(QueueUrl=self.incidents_queue_url, ReceiptHandle=receipt_handle)
            return {"status": "ignored_non_alarm", "state": event.get("state")}

        incident_id = f"INC-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:4].upper()}"
        hb_done, hb_thread, lock_lost = self._start_visibility_extender(receipt_handle, incident_id=incident_id)
        lock_acquired = False
        idempotency_recorded = False
        incident_created = False
        dedupe_ttl = int(os.getenv("INCIDENT_DEDUPE_TTL_SECONDS", "180"))

        try:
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

            try:
                is_new = self.store.check_and_record_idempotency(
                    idempotency_key=event["idempotency_key"],
                    incident_id=incident_id,
                    ttl_seconds=dedupe_ttl,
                    allow_in_progress_takeover=True,
                )
            except TypeError:
                is_new = self.store.check_and_record_idempotency(
                    idempotency_key=event["idempotency_key"],
                    incident_id=incident_id,
                    ttl_seconds=dedupe_ttl,
                )
            if not is_new:
                if receipt_handle:
                    self.sqs.delete_message(QueueUrl=self.incidents_queue_url, ReceiptHandle=receipt_handle)
                return {"status": "deduplicated", "idempotency_key": event["idempotency_key"]}
            idempotency_recorded = True

            ownership_checker = getattr(self.store, "validate_incident_lock_ownership", None)
            safety_policy.set_incident_lock(incident_id, ownership_checker=ownership_checker)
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

            # Validate lock ownership + actual structured recovery verification + objective post-snapshot
            lock_still_owned = not lock_lost.is_set()
            if lock_still_owned and callable(ownership_checker):
                lock_still_owned = bool(ownership_checker(incident_id))

            structured_ver = safety_policy.get_last_verification_result()
            ver_ok, ver_reasons = self._is_structured_verification_resolved(structured_ver)

            provider = get_cloud_provider()
            post_snap = provider.live_telemetry_snapshot() if hasattr(provider, "live_telemetry_snapshot") else {}
            ecs_info = post_snap.get("ecs") or {}
            metrics = post_snap.get("metrics") or {}
            err_pct = metrics.get("error_rate_pct")
            sla_err = max_error_rate_pct()
            known_good_env = (os.getenv("KNOWN_GOOD_TASK_DEFINITION_ARN") or "").strip()
            known_good_ok = (
                ecs_info.get("matches_known_good") is True
                if known_good_env
                else ecs_info.get("matches_known_good") is not False
            )
            rollout_ok = not bool(ecs_info.get("deployment_in_progress"))
            tasks_ok = ecs_info.get("all_running_tasks_match_active") is not False
            sqs_info = post_snap.get("sqs") or {}
            running_cnt = ecs_info.get("running_count")
            desired_cnt = ecs_info.get("desired_count")
            post_snap_ok = (
                post_snap.get("data_quality") == "fresh"
                and ecs_info.get("status") == "ok"
                and running_cnt is not None
                and running_cnt == desired_cnt
                and int(running_cnt) >= 1
                and rollout_ok
                and tasks_ok
                and known_good_ok
                and (err_pct is not None and err_pct <= sla_err)
                and sqs_info.get("dlq_count") in (0, None)
            )

            interrupted = self.stop_event.is_set()
            final_ok = lock_still_owned and ver_ok and post_snap_ok and not interrupted
            final_status = "RESOLVED" if final_ok else "ESCALATED"
            mttr_sec = time.monotonic() - started_mono

            if interrupted:
                ver_reasons.append("Worker shutdown requested (SIGTERM/SIGINT) before incident completion")
            if not lock_still_owned:
                ver_reasons.append("Incident lock ownership lost during execution")
            if not post_snap_ok:
                ver_reasons.append("Post-remediation cluster snapshot is not healthy/fresh")

            self.store.append_event(
                incident_id,
                step="VERIFY",
                title=f"Investigation complete ({final_status})",
                details=reply_text[:1500] if final_ok else f"Escalated: {'; '.join(ver_reasons)}",
                status="SUCCESS" if final_ok else "WARN",
            )

            self.store.finalize_incident(
                incident_id=incident_id,
                status=final_status,
                root_cause=reply_text[:1500],
                remediation_summary=reply_text[:500],
                safety_checks=audit_entries,
                verification={
                    "all_recovered": bool((structured_ver or {}).get("all_recovered")) if structured_ver else False,
                    "stability": (structured_ver or {}).get("stability"),
                    "verification_checkpoints": (structured_ver or {}).get("verification_checkpoints"),
                    "checkpoints_passed": (structured_ver or {}).get("checkpoints_passed"),
                    "distinct_metric_observations": (structured_ver or {}).get("distinct_metric_observations"),
                    "canary_verification": (structured_ver or {}).get("canary_verification"),
                    "orders_reconciliation": (structured_ver or {}).get("orders_reconciliation"),
                    "dlq_unrecovered_count": (structured_ver or {}).get("dlq_unrecovered_count"),
                    "escalation_reasons": ver_reasons if not final_ok else [],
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

            if final_ok and hasattr(self.store, "mark_idempotency_resolved"):
                try:
                    self.store.mark_idempotency_resolved(
                        event["idempotency_key"], incident_id, ttl_seconds=dedupe_ttl
                    )
                except Exception:
                    pass
            elif interrupted and idempotency_recorded and hasattr(self.store, "release_incomplete_idempotency"):
                try:
                    self.store.release_incomplete_idempotency(event["idempotency_key"], incident_id)
                except Exception:
                    pass

            if lock_still_owned and not interrupted and receipt_handle:
                self.sqs.delete_message(QueueUrl=self.incidents_queue_url, ReceiptHandle=receipt_handle)

            return {
                "status": "interrupted" if interrupted else final_status,
                "incident_id": incident_id,
                "mttr_seconds": round(mttr_sec, 2),
            }

        except Exception as exc:
            err_msg = f"{type(exc).__name__}: {exc}"
            if idempotency_recorded and hasattr(self.store, "release_incomplete_idempotency"):
                try:
                    self.store.release_incomplete_idempotency(event["idempotency_key"], incident_id)
                except Exception:
                    pass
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
