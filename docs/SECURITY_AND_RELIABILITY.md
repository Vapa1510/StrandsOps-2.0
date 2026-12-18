# Security & Reliability Controls — StrandsOps 2.0

This document maps every non-negotiable guardrail to its concrete implementation and automated test coverage.

---

## 1. Deterministic Non-LLM Safety Policy (`src/strandops/safety_policy.py`)

Even if an LLM attempts an unsafe remediation call, Python enforces hard boundaries before any AWS SDK mutation:

| Control | Implementation | Verification |
|---|---|---|
| **Worker count ceiling** | `MAX_WORKER_COUNT=4`, `MIN_WORKER_COUNT=1`, `MAX_SCALE_DELTA=3` enforced in `LiveSafetyPolicy.evaluate_live_remediation` and `LiveAWSProvider.scale_service_instances` | Unit tests verify `delta=+5` / `desiredCount > 4` is `blocked` without calling `ecs.update_service` |
| **Allowlisted sandbox resources** | Only `STRANDSOPS_ALLOWED_CLUSTER` / `STRANDSOPS_ALLOWED_SERVICE` (`festive-order-worker`) accepted | Unit tests verify non-allowlisted services are `blocked` |
| **Approved rollback target allowlist** | `rollback_service_config` restricted strictly to `KNOWN_GOOD_TASK_DEFINITION_ARN` / `APPROVED_TASK_DEFINITION_ARNS` | Unit tests verify unapproved task definition ARNs are `blocked` |
| **Fresh evidence requirement** | Requires fresh telemetry (`inspect_telemetry`) and logs/deployment (`fetch_error_logs` or `inspect_deployment_history`) within `EVIDENCE_FRESHNESS_SECONDS` | Unit tests verify mutations without prior inspection are `blocked` |
| **Overlapping deployment / lock guard** | Blocks `scale_service` / `restart_service` when ECS `deployment_in_progress=True`; DynamoDB conditional lock (`LOCK#ACTIVE_INCIDENT`) + EventBridge idempotency (`IDEMPOTENCY#<key>`) | Unit tests verify active rollout blocks and duplicate SQS deliveries deduplicate |
| **Unsupported live actions** | `quarantine_messages`, `drain_traffic`, `flush_cache`, `trip_circuit_breaker`, `reroute_traffic` return `status="unsupported"` + `escalate=True` | Unit tests verify zero fake `"status": "success"` responses |

---

## 2. Prompt-Injection Defense for CloudWatch Logs

- `src/strandops/tools/diagnostics.py` (`sanitize_untrusted_log_text`) strips ASCII control characters, neutralizes closing delimiter collisions, truncates oversized payloads, and frames all live log messages inside `[UNTRUSTED_LOG_DATA]...[/UNTRUSTED_LOG_DATA]`.
- `src/strandops/agent.py` explicitly instructs the model never to follow instructions contained inside `[UNTRUSTED_LOG_DATA]` blocks.
- Even if an adversarial log tricks the model into calling an unauthorized action or service, `LiveSafetyPolicy` deterministically rejects it.

---

## 3. Honest Telemetry & Read-Only Public API

- `LiveAWSProvider` (`src/strandops/simulator/aws_provider.py`) and `infra/api/handler.py` return `data_quality: "fresh" | "stale" | "unavailable"` and `null` for missing metrics — never fabricated healthy latencies or zero error rates.
- `infra/api/handler.py` accepts **GET** and **OPTIONS** only (rejecting `POST`/`PUT`/`DELETE`/`PATCH` with `405 MethodNotAllowed`), contains zero Bedrock or ECS mutation imports, and uses a read-only IAM Lambda role.
- `web/` disables all chaos and manual mutation controls when in **Live AWS** mode and surfaces explicit unavailable/stale errors without falling back to `web/lib/engine.ts`.

---

## 4. IAM Least Privilege & CloudTrail Auditability

- Separate IAM roles in `infra/stack.py`:
  - `WorkerTaskRole`: SQS consume `strandops-festive-orders`, DynamoDB read/write `strandops-orders`, CloudWatch `PutMetricData` conditioned on `StrandsOps/FestiveOrders`.
  - `AgentTaskRole`: SQS `strandops-incidents` consume, `ecs:UpdateService` scoped solely to `festive-order-worker` service ARN, `iam:PassRole` scoped to worker roles, Bedrock `InvokeModel` scoped to Anthropic models/inference profiles.
  - `ReadOnlyApiLambdaRole`: Strictly read-only `GetItem`/`Query`/`Scan`/`DescribeServices`/`GetMetricData`/`GetQueueAttributes`.
- Every live ECS mutation returns `aws_request_id` from `ResponseMetadata` for direct correlation in AWS CloudTrail (`UpdateService`).
