"""Deterministic Non-LLM Safety Policy Layer for StrandsOps 2.0.

Enforces hard operational guardrails in Python outside the LLM before any
live AWS remediation can execute:
1. Action allowlist (only bounded ECS scale, rollback, restart allowed live)
2. Resource allowlist (only configured sandbox cluster & service)
3. Worker count & scale delta bounds ([MIN_WORKER_COUNT, MAX_WORKER_COUNT], MAX_SCALE_DELTA)
4. Approved rollback task definition allowlist (KNOWN_GOOD_TASK_DEFINITION_ARN)
5. Fresh diagnostic evidence check (telemetry + logs/deployment inspected recently)
6. Overlapping mutation & deployment-in-progress guard
"""
from __future__ import annotations

import os
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional


_LIVE_SUPPORTED_ACTIONS = {"scale_service", "rollback_config"}
_SIMULATOR_ONLY_ACTIONS = {
    "restart_service",
    "quarantine_messages",
    "drain_traffic",
    "flush_cache",
    "trip_circuit_breaker",
    "reroute_traffic",
}


class LiveSafetyPolicy:
    """Thread-safe deterministic guardrail state & evaluator for live AWS mutations."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._evidence: Dict[str, float] = {}
        self._mutation_in_progress = False
        self._active_incident_lock_id: Optional[str] = None
        self._lock_ownership_checker: Optional[Callable[[str], bool]] = None
        self._audit_log: List[Dict[str, Any]] = []
        self._last_postmortem: Optional[str] = None
        self._last_remediation_utc: Optional[datetime] = None
        self._last_remediation_action: Optional[str] = None
        self._intended_task_definition: Optional[str] = None
        self._intended_desired_count: Optional[int] = None
        self._last_verification_result: Optional[Dict[str, Any]] = None
        self._active_run_ids: List[str] = []

    def set_last_postmortem(self, markdown: Optional[str]) -> None:
        with self._lock:
            self._last_postmortem = markdown

    def get_last_postmortem(self) -> Optional[str]:
        with self._lock:
            return self._last_postmortem

    def record_evidence(self, kind: str, timestamp_mono: Optional[float] = None) -> None:
        with self._lock:
            self._evidence[kind] = timestamp_mono if timestamp_mono is not None else time.monotonic()

    def clear_evidence(self) -> None:
        with self._lock:
            self._evidence.clear()
            self._last_remediation_utc = None
            self._last_remediation_action = None
            self._intended_task_definition = None
            self._intended_desired_count = None
            self._last_verification_result = None
            self._active_run_ids.clear()

    def set_incident_lock(
        self,
        incident_id: Optional[str],
        ownership_checker: Optional[Callable[[str], bool]] = None,
    ) -> None:
        with self._lock:
            self._active_incident_lock_id = incident_id
            self._lock_ownership_checker = ownership_checker if incident_id else None

    def validate_active_incident_lock(self) -> tuple[bool, str]:
        with self._lock:
            inc_id = self._active_incident_lock_id
            checker = self._lock_ownership_checker
        if inc_id and checker is not None:
            try:
                if not bool(checker(inc_id)):
                    return False, f"Blocked: incident lock ownership lost for '{inc_id}'."
            except Exception as exc:
                return False, f"Blocked: failed to validate incident lock ownership for '{inc_id}': {type(exc).__name__}"
        return True, "Incident lock ownership valid."

    def record_remediation(
        self,
        action: str,
        target: str,
        intended_task_definition: Optional[str] = None,
        intended_desired_count: Optional[int] = None,
        timestamp_utc: Optional[datetime] = None,
    ) -> None:
        with self._lock:
            self._last_remediation_utc = timestamp_utc or datetime.now(timezone.utc)
            self._last_remediation_action = action
            if intended_task_definition:
                self._intended_task_definition = intended_task_definition
            if intended_desired_count is not None:
                self._intended_desired_count = int(intended_desired_count)
            # Invalidate any pre-remediation verification result
            self._last_verification_result = None

    def get_last_remediation_at(self) -> Optional[datetime]:
        with self._lock:
            return self._last_remediation_utc

    def get_last_remediation_action(self) -> Optional[str]:
        with self._lock:
            return self._last_remediation_action

    def get_intended_task_definition(self) -> Optional[str]:
        with self._lock:
            return self._intended_task_definition

    def get_intended_desired_count(self) -> Optional[int]:
        with self._lock:
            return self._intended_desired_count

    def record_verification_result(self, result: Dict[str, Any]) -> None:
        with self._lock:
            self._last_verification_result = dict(result)

    def get_last_verification_result(self) -> Optional[Dict[str, Any]]:
        with self._lock:
            return dict(self._last_verification_result) if self._last_verification_result is not None else None

    def record_run_ids(self, run_ids: List[str]) -> None:
        with self._lock:
            for rid in run_ids:
                clean = str(rid or "").strip()
                if clean and not clean.startswith("canary") and clean not in self._active_run_ids:
                    self._active_run_ids.append(clean)

    def get_active_run_ids(self) -> List[str]:
        with self._lock:
            return list(self._active_run_ids)

    def acquire_mutation_lock(self) -> bool:
        with self._lock:
            if self._mutation_in_progress:
                return False
            self._mutation_in_progress = True
            return True

    def release_mutation_lock(self) -> None:
        with self._lock:
            self._mutation_in_progress = False

    def get_audit_log(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._audit_log)

    def clear_audit_log(self) -> None:
        with self._lock:
            self._audit_log.clear()
            self._last_postmortem = None
            self._last_verification_result = None

    def _record_decision(self, decision: Dict[str, Any]) -> Dict[str, Any]:
        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            **decision,
        }
        with self._lock:
            self._audit_log.append(entry)
        return entry

    def check_fresh_evidence(self) -> tuple[bool, str]:
        freshness = float(os.getenv("EVIDENCE_FRESHNESS_SECONDS", "300"))
        now = time.monotonic()
        with self._lock:
            tel_ts = self._evidence.get("telemetry")
            logs_ts = self._evidence.get("logs")
            dep_ts = self._evidence.get("deployment")

        if tel_ts is None or (now - tel_ts) > freshness:
            return False, (
                f"Blocked: fresh telemetry evidence required within {int(freshness)}s "
                "(call inspect_telemetry first)."
            )
        diag_ts = max([t for t in (logs_ts, dep_ts) if t is not None], default=None)
        if diag_ts is None or (now - diag_ts) > freshness:
            return False, (
                f"Blocked: fresh diagnostic evidence (logs or deployment history) required within "
                f"{int(freshness)}s (call fetch_error_logs or inspect_deployment_history first)."
            )
        return True, "Fresh diagnostic evidence verified."

    def evaluate_live_remediation(
        self,
        cloud_provider: Any,
        action: str,
        target: str,
        parameters: Optional[Dict[str, Any]] = None,
        require_evidence: bool = True,
    ) -> Dict[str, Any]:
        params = parameters if isinstance(parameters, dict) else {}
        act = str(action or "").strip().lower()
        tgt = str(target or "").strip().lower().replace(" ", "-").replace("_", "-")

        # 1. Action allowlist
        if act in _SIMULATOR_ONLY_ACTIONS:
            return self._record_decision({
                "allowed": False,
                "status": "unsupported",
                "escalate": True,
                "action": act,
                "target": tgt,
                "rule": "LIVE_ACTION_ALLOWLIST",
                "reason": f"Action '{act}' is disabled in live AWS sandbox mode; escalate to human operator.",
            })
        if act not in _LIVE_SUPPORTED_ACTIONS:
            return self._record_decision({
                "allowed": False,
                "status": "blocked",
                "escalate": True,
                "action": act,
                "target": tgt,
                "rule": "LIVE_ACTION_ALLOWLIST",
                "reason": f"Unknown or unapproved live action '{act}'. Allowed: {sorted(_LIVE_SUPPORTED_ACTIONS)}.",
            })

        # 2. Target resource allowlist
        allowed_services = [s.lower() for s in cloud_provider._allowed_services()]
        if tgt not in allowed_services:
            return self._record_decision({
                "allowed": False,
                "status": "blocked",
                "escalate": True,
                "action": act,
                "target": tgt,
                "rule": "SANDBOX_RESOURCE_ALLOWLIST",
                "reason": f"Target '{tgt}' is outside allowlisted sandbox services {allowed_services}.",
            })

        # 3. Fresh diagnostic evidence requirement
        if require_evidence:
            ok_ev, ev_msg = self.check_fresh_evidence()
            if not ok_ev:
                return self._record_decision({
                    "allowed": False,
                    "status": "blocked",
                    "escalate": False,
                    "action": act,
                    "target": tgt,
                    "rule": "FRESH_EVIDENCE_REQUIRED",
                    "reason": ev_msg,
                })

        # 4. Incident lock ownership & concurrent mutation guard
        lock_ok, lock_msg = self.validate_active_incident_lock()
        if not lock_ok:
            return self._record_decision({
                "allowed": False,
                "status": "blocked",
                "escalate": True,
                "action": act,
                "target": tgt,
                "rule": "INCIDENT_LOCK_OWNERSHIP",
                "reason": lock_msg,
            })

        with self._lock:
            mutation_busy = self._mutation_in_progress
        if mutation_busy:
            return self._record_decision({
                "allowed": False,
                "status": "blocked",
                "escalate": False,
                "action": act,
                "target": tgt,
                "rule": "OVERLAPPING_MUTATION_LOCK",
                "reason": "Another remediation mutation is currently in progress.",
            })

        # 5. Live ECS state checks (deployment in progress, scale bounds, rollback ARN allowlist)
        dep_info = cloud_provider.get_deployment_history(tgt)
        if dep_info.get("status") != "ok":
            return self._record_decision({
                "allowed": False,
                "status": "blocked",
                "escalate": True,
                "action": act,
                "target": tgt,
                "rule": "ECS_STATE_VERIFICATION",
                "reason": dep_info.get("error", "Unable to verify ECS service state before mutating."),
            })

        if act == "scale_service" and dep_info.get("deployment_in_progress"):
            return self._record_decision({
                "allowed": False,
                "status": "blocked",
                "escalate": False,
                "action": act,
                "target": tgt,
                "rule": "ECS_DEPLOYMENT_IN_PROGRESS",
                "reason": "Blocked: an ECS deployment is currently IN_PROGRESS on the target service.",
            })

        if act == "scale_service":
            raw_delta = params.get("delta", 1)
            if isinstance(raw_delta, bool):
                return self._record_decision({
                    "allowed": False,
                    "status": "blocked",
                    "escalate": False,
                    "action": act,
                    "target": tgt,
                    "rule": "SCALE_PARAMETER_VALIDATION",
                    "reason": f"Invalid scale delta '{raw_delta}'.",
                })
            try:
                delta = int(raw_delta)
            except (TypeError, ValueError):
                return self._record_decision({
                    "allowed": False,
                    "status": "blocked",
                    "escalate": False,
                    "action": act,
                    "target": tgt,
                    "rule": "SCALE_PARAMETER_VALIDATION",
                    "reason": f"Invalid scale delta '{params.get('delta')}'.",
                })

            max_delta = cloud_provider._max_scale_delta()
            min_w = cloud_provider._min_worker_count()
            max_w = cloud_provider._max_worker_count()
            current_desired = int(dep_info.get("desired_count") or 1)
            new_desired = current_desired + delta

            if delta == 0:
                return self._record_decision({
                    "allowed": False,
                    "status": "blocked",
                    "escalate": False,
                    "action": act,
                    "target": tgt,
                    "rule": "SCALE_DELTA_NONZERO",
                    "reason": "Scale delta cannot be 0.",
                })
            if abs(delta) > max_delta:
                return self._record_decision({
                    "allowed": False,
                    "status": "blocked",
                    "escalate": True,
                    "action": act,
                    "target": tgt,
                    "rule": "MAX_SCALE_DELTA",
                    "reason": f"Requested scale delta {delta} exceeds MAX_SCALE_DELTA={max_delta}.",
                })
            if new_desired < min_w or new_desired > max_w:
                return self._record_decision({
                    "allowed": False,
                    "status": "blocked",
                    "escalate": True,
                    "action": act,
                    "target": tgt,
                    "rule": "MAX_WORKER_COUNT",
                    "reason": (
                        f"Requested worker count {new_desired} (current {current_desired} + {delta}) "
                        f"exceeds sandbox bounds [{min_w}, {max_w}]."
                    ),
                })

        if act == "rollback_config":
            approved = cloud_provider._approved_task_definitions()
            if not approved:
                return self._record_decision({
                    "allowed": False,
                    "status": "blocked",
                    "escalate": True,
                    "action": act,
                    "target": tgt,
                    "rule": "APPROVED_TASK_DEFINITION_REQUIRED",
                    "reason": "KNOWN_GOOD_TASK_DEFINITION_ARN is not configured; cannot execute rollback.",
                })
            tv = str(params.get("target_version", "previous")).strip()
            if tv.lower() not in ("", "previous", "known-good", "known_good", "stable", "default") and tv not in approved:
                return self._record_decision({
                    "allowed": False,
                    "status": "blocked",
                    "escalate": True,
                    "action": act,
                    "target": tgt,
                    "rule": "APPROVED_TASK_DEFINITION_ALLOWLIST",
                    "reason": f"Task definition '{tv}' is not in APPROVED_TASK_DEFINITION_ARNS.",
                })

        return self._record_decision({
            "allowed": True,
            "status": "approved",
            "escalate": False,
            "action": act,
            "target": tgt,
            "rule": "ALL_LIVE_POLICY_CHECKS_PASSED",
            "reason": "Action complies with allowlist, bounds, evidence freshness, and rollout safety rules.",
        })


safety_policy = LiveSafetyPolicy()
