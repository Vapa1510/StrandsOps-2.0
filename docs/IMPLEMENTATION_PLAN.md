# StrandsOps 2.0 — Implementation Plan

**Branch:** `hackathon/strandops-v2` (branched from `pre-festive-upgrade` tag)  
**Target Domain:** Autonomous Reliability Engineer for Festive Commerce on AWS

---

## Architecture Target

```
Order Generator / Chaos Scripts
  ──▶ SQS (strandops-festive-orders) ──▶ SQS DLQ
        │
        ▼ (long poll)
  ECS Fargate: festive-order-worker
        ├──▶ DynamoDB (strandops-orders)
        └──▶ CloudWatch Logs & Custom Metrics
                │
                ▼ (Alarm ALARM)
          EventBridge Rule ──▶ SQS (strandops-incidents)
                                    │
                                    ▼ (long poll)
                              ECS Fargate: StrandsOps Agent (Bedrock + Strands SDK)
                                ├──▶ Inspect & Bounded UpdateService (ECS/SQS/CW/DynamoDB)
                                └──▶ DynamoDB (strandops-incidents)
                                          │
                                          ▼ (read-only)
                                    Lambda + API Gateway HTTP API
                                          │
                                          ▼ (HTTPS JSON)
                                    Next.js Dashboard (Live AWS | Simulation)
```

---

## Dependency-Ordered Phases & Acceptance Criteria

### Phase 1 & 2 — Hygiene, Audit & Documentation
- Tag `pre-festive-upgrade` on `main`, develop on `hackathon/strandops-v2`.
- Fix `.venv` editable installation to point to the current workspace.
- Create `docs/BASELINE_AUDIT.md`, `docs/IMPLEMENTATION_PLAN.md`, `docs/DEVELOPMENT_RULES.md`.
- **Acceptance:** Baseline pytest suite runs cleanly against local workspace without hitting live AWS.

### Phase 3 — Credential Resolution & AWS Preflight Tooling
- Update `src/strandops/agent.py` to remove hardcoded `"379264687588"` account fallback and use boto3 default credential resolution (IAM roles, SSO, STS, env vars).
- Create `scripts/aws_preflight.py` to validate local toolchain (`python`, `node`, `docker`, `aws`, `cdk`), STS identity, region, Bedrock Converse invocation, and Strands `@tool` round-trip.
- Update `.env.example` with StrandsOps 2.0 AWS/DynamoDB/ECS/safety variables.
- **Acceptance:** `get_provider_info()` works for IAM/STS/env chains; unit tests pass.

### Phase 4 — Real Festive Order Workload & AWS CDK Infrastructure
- Build `workload/`:
  - `worker.py`: SQS long-polling consumer, conditional idempotent DynamoDB writes, post-persist delete, visibility extension, graceful `SIGTERM`, structured JSON logs, CloudWatch EMF/metric publishing, `WORKER_FAULT_MODE=healthy|faulty`.
  - `order_generator.py`: Synthetic festive order generator (`GIFT-XXXX`, `run_id`, `product`, `quantity`, `amount_inr`) writing initial `PENDING` records to DynamoDB and sending to SQS.
  - `Dockerfile`, `requirements.txt`, `README.md`.
- Build `infra/` AWS CDK v2 Python stack:
  - VPC (public subnets, no NAT Gateway cost, outbound internet, no inbound rules to worker/agent).
  - SQS `strandops-festive-orders` + DLQ, `strandops-incidents` + DLQ.
  - DynamoDB `strandops-orders` (PK `order_id`, GSIs on `run_id` and `status`) and `strandops-incidents` (PK `incident_id`, SK `item_type`).
  - ECS Cluster `strandops-hackathon`, worker Fargate service (`desiredCount=1`, no native ECS auto-scaling), CloudWatch Alarm `strandops-order-backlog`.
  - Least-privilege IAM roles + `Project=StrandsOpsV2` / `Environment=HackathonSandbox` tags.
- **Acceptance:** Worker unit tests pass; `cdk synth` succeeds locally with zero errors (no `cdk deploy` without explicit user approval).

### Phase 5 — `LiveAWSProvider` & Explicit Telemetry Contract
- Upgrade `src/strandops/simulator/aws_provider.py`:
  - Real boto3 telemetry from ECS, SQS, CloudWatch Metrics, CloudWatch Logs, and DynamoDB order counts.
  - Explicit `live_telemetry_snapshot()` contract (`source: "aws-live"`, `data_quality: "fresh" | "stale" | "unavailable"`, `null` with reasons on missing data).
  - Bounded `scale_service_instances()` (`[1, MAX_WORKER_COUNT]`, `MAX_SCALE_DELTA`), allowlisted `rollback_service_config()` (`KNOWN_GOOD_TASK_DEFINITION_ARN`), and explicit structured rejection for unsupported live mutations.
- **Acceptance:** Comprehensive mocked boto3 unit tests cover access denied, stale/missing metrics, scaling bounds, unapproved rollback rejection, and active rollout blocks.

### Phase 6 & 7 — Agent Reasoning, Deterministic Safety Policy & Business Verification
- Add `src/strandops/safety_policy.py` (deterministic non-LLM guardrail layer).
- Add `src/strandops/tools/deployment.py` (`inspect_deployment_history`).
- Upgrade `fetch_error_logs` to frame log messages as `[UNTRUSTED_LOG_DATA]...[/UNTRUSTED_LOG_DATA]`.
- Upgrade `execute_remediation`, `verify_system_recovery` (ECS stability, queue draining, DynamoDB order reconciliation, live synthetic canary order), `generate_incident_postmortem`, and `agent.py` prompt.
- **Acceptance:** Safety policy tests, prompt-injection framing tests, and live recovery verification tests pass.

### Phase 8 & 9 — ECS Agent Runtime & EventBridge Auto-Triggering
- Add `src/strandops/runtime/incident_store.py` (DynamoDB lifecycle, idempotency, distributed conditional lock, timeline events, postmortem, heartbeat, dashboard snapshot) and `src/strandops/runtime/incident_worker.py` (SQS poll + visibility extender + agent runner).
- Add `Dockerfile.agent` and extend `infra/stack.py` with agent Fargate service + CloudWatch Alarm -> EventBridge Rule -> SQS `strandops-incidents` resource policy.
- **Acceptance:** Runtime unit tests pass; `cdk synth` includes EventBridge rule, agent service, and IAM policies.

### Phase 10 — Read-Only AWS API & Unified Next.js Dashboard
- Add `infra/api/handler.py` (read-only Lambda behind API Gateway HTTP API: `GET /health`, `GET /dashboard`, `GET /incidents`, `GET /incidents/{id}`, `GET /incidents/{id}/postmortem`) + CDK wiring.
- Upgrade `web/` with `web/lib/api.ts`, **Live AWS | Simulation** toggle in `Header`, **Festive Business-Impact Panel**, disabled public mutation controls in Live AWS mode, and explicit `loading | stale | unavailable` states.
- **Acceptance:** Lambda handler unit tests pass; `npm run lint`, `npx tsc --noEmit`, `npm run build` succeed.

### Phase 11–16 — Operator Chaos Scripts, Benchmarks, Security Docs & Submission Docs
- Add `scripts/inject_traffic_surge.py`, `scripts/inject_faulty_deployment.py`, `scripts/trigger_investigation.py`, `scripts/reset_demo.py`, `scripts/run_benchmark.py`.
- Add `docs/SECURITY_AND_RELIABILITY.md`, `docs/ARCHITECTURE.md`, `amplify.yml`, and update `README.md`, `DEMO.md`, `VIDEO.md` with honest verified status.
- **Acceptance:** Full Python `pytest` suite and Next.js build pass cleanly; CDK synth succeeds. Live deployment awaits explicit user approval.
