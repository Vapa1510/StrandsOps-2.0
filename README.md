# StrandsOps 2.0

**AWS-Native Autonomous Reliability Agent for Festive Commerce**

Built with the [Strands Agents SDK](https://strandsagents.com), **Amazon Bedrock**, **Amazon ECS Fargate**, **Amazon SQS + DLQ**, **Amazon DynamoDB**, **Amazon CloudWatch**, **Amazon EventBridge**, **AWS Lambda + API Gateway HTTP API**, and **AWS CDK v2**.

| Surface / Resource | Details |
|---|---|
| **StrandsOps 2.0 Repository** | [github.com/Vapa1510/StrandsOps-2.0](https://github.com/Vapa1510/StrandsOps-2.0) (`main`) |
| **StrandsOps 2.0 Public Dashboard (Vercel)** | [https://strandsops-2-0.vercel.app](https://strandsops-2-0.vercel.app) (**Live AWS Read-Only** + **Simulation** toggle) |
| **Demo Video (≤ 3 min)** | [https://youtu.be/JKQ0J_Pmqy0](https://youtu.be/JKQ0J_Pmqy0) |
| **Deployed Read-Only AWS API (`us-east-1`)** | [https://3yye56mpo1.execute-api.us-east-1.amazonaws.com](https://3yye56mpo1.execute-api.us-east-1.amazonaws.com) (`/health`, `/dashboard`, `/incidents`) |
| **Previous v1 Simulation Baseline (Separate Repo)** | [`Vapa1510/strandops-sre`](https://github.com/Vapa1510/strandops-sre) · [https://strandops-sre.vercel.app](https://strandops-sre.vercel.app) (in-memory browser simulation only) |
| **Architecture, Audit & Security Docs** | [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) · [`docs/RELEASE_READINESS_REPORT.md`](docs/RELEASE_READINESS_REPORT.md) · [`docs/SECURITY_AND_RELIABILITY.md`](docs/SECURITY_AND_RELIABILITY.md) · [`docs/DEPLOYMENT_LOG.md`](docs/DEPLOYMENT_LOG.md) |

---

## 1. What StrandsOps 2.0 Does

**Problem & Audience:** During Indian festive commerce flash sales, small and mid-sized e-commerce businesses experience sudden traffic surges and risky code releases without dedicated 24/7 SRE/DevOps teams. Two distinct failures—a capacity traffic surge and a faulty software deployment—both look identical from an SQS queue backlog alarm, yet scaling up a broken release makes customer order failures worse.

StrandsOps 2.0 connects a real AWS festive checkout pipeline (`StrandsOpsV2Stack` in `us-east-1`) to an EventBridge-triggered autonomous SRE agent and a strictly read-only public dashboard:

- **Order Pipeline:** `Order Generator` → **Amazon SQS** (`strandops-festive-orders` + DLQ) → **ECS Fargate** (`festive-order-worker`, no native auto-scaling) → **Amazon DynamoDB** (`strandops-orders`) + **CloudWatch** (`/strandops/order-worker`, `StrandsOps/FestiveOrders`).
- **Autonomous Loop:** **CloudWatch Alarms** (`strandops-order-backlog`, `strandops-order-errors`) → **EventBridge Rule** (`strandops-backlog-alarm-to-sqs`) → **SQS** (`strandops-incidents`) → **ECS Fargate** (`strandsops-agent-worker`, Strands Agents SDK + Amazon Bedrock + deterministic `LiveSafetyPolicy`) → **DynamoDB** (`strandops-incidents`).
- **Public Read-Only Surface:** **API Gateway HTTP API** (`3yye56mpo1`) + **AWS Lambda** (`strandops-readonly-api`) → **Vercel Next.js Dashboard** (`https://strandsops-2-0.vercel.app`).
- **AWS Open Source & Services:** Built with **Strands Agents SDK** (`strands-agents`), **AWS CDK v2** (`aws-cdk-lib` / `constructs`), and **boto3**, orchestrating **Amazon ECS Fargate**, **Amazon SQS + DLQs**, **Amazon DynamoDB**, **Amazon CloudWatch**, **Amazon EventBridge**, **AWS Lambda**, **Amazon API Gateway HTTP API**, **Amazon Bedrock**, **Amazon VPC**, **Amazon ECR**, and **AWS IAM**.

Full Mermaid diagram: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

### Two Canonical Failure Scenarios
1. **Festive Traffic Surge (`scripts/inject_traffic_surge.py`)** — Burst order rate (`4.0/s`) exceeds 1-worker throughput (`~2.2/s`) while error rate stays low and the known-good task definition (`festive-order-worker:1`) is active. StrandsOps scales `festive-order-worker` within bounded sandbox limits (`[1, MAX_WORKER_COUNT=4]`).
2. **Faulty Deployment (`scripts/inject_faulty_deployment.py`)** — Rolls out `festive-order-worker-faulty:1` (`WORKER_FAULT_MODE=faulty`). Workers stay running while logging `FestiveCheckoutTaxEngineError` and failing orders. StrandsOps inspects logs and `inspect_deployment_history`, then rolls back strictly to `KNOWN_GOOD_TASK_DEFINITION_ARN`.

---

## 2. Key Guardrails & Reliability Guarantees

- **No Fabricated Telemetry:** `LiveAWSProvider` (`src/strandops/simulator/aws_provider.py`) and `infra/api/handler.py` report explicit `data_quality` (`fresh | stale | unavailable`) and `null` on missing metrics. When no orders flowed in the trailing 5-minute window, `/dashboard` honestly reports `data_quality: "stale"` and `null` CloudWatch window metrics.
- **No Silent Fallback to Simulation:** Live AWS mode never falls back to the in-memory simulator on error.
- **Deterministic Non-LLM Safety Policy (`src/strandops/safety_policy.py`):** Enforces service/cluster allowlists, `MAX_WORKER_COUNT=4`, `MAX_SCALE_DELTA=3`, `APPROVED_TASK_DEFINITION_ARNS`, fresh diagnostic evidence checks, and active rollout / DynamoDB incident locks outside the LLM.
- **Prompt-Injection Defense:** Worker logs are stripped of control characters, truncated, and wrapped in `[UNTRUSTED_LOG_DATA]...[/UNTRUSTED_LOG_DATA]`.
- **Business-Level Recovery Proof (`verify_system_recovery`):** Verifies ECS rollout stability, SQS backlog draining, DynamoDB order reconciliation, and a live synthetic **canary order** reaching `COMPLETED` before closing an incident.
- **Strictly Read-Only Public HTTP API:** API Gateway routes expose only `GET /health`, `GET /dashboard`, `GET /incidents`, `GET /incidents/{id}`, and `GET /incidents/{id}/postmortem`. Non-GET requests (`POST /dashboard`) are rejected at API Gateway with `404 Not Found` (and `405 MethodNotAllowed` defensively in Lambda).

---

## 3. New Contributions (v1 Simulation Baseline vs. StrandsOps 2.0)

| Area | v1 Simulation Baseline (`Vapa1510/strandops-sre`) | StrandsOps 2.0 (`Vapa1510/StrandsOps-2.0`) |
|---|---|---|
| **Target Workload** | In-memory Python simulator & browser simulation only ([`strandops-sre.vercel.app`](https://strandops-sre.vercel.app)) | Real festive checkout pipeline (`workload/`): SQS (`strandops-festive-orders`) → ECS Fargate (`festive-order-worker`) → DynamoDB (`strandops-orders`) + CloudWatch EMF metrics |
| **AWS Telemetry & Actions** | `LiveAWSProvider` returned fabricated healthy defaults on error and stubbed remediation methods | Real boto3 ECS, SQS, CloudWatch Metrics/Logs/Alarms, and DynamoDB queries with explicit `data_quality` (`fresh` / `stale` / `unavailable`) and `null` on missing metrics |
| **Autonomous Triggering** | Manual chat / Streamlit / CLI invocation | CloudWatch Alarms (`strandops-order-backlog`, `strandops-order-errors`) → EventBridge Rule (`strandops-backlog-alarm-to-sqs`) → SQS (`strandops-incidents`) → ECS Fargate `strandsops-agent-worker` |
| **Infrastructure as Code** | None | Complete AWS CDK v2 Python stack (`infra/stack.py`, `StrandsOpsV2Stack`) with public-subnet VPC (zero NAT cost), least-privilege IAM roles, SQS + DLQs, DynamoDB tables + GSIs, ECS services, and API Gateway + Lambda |
| **Safety & Prompt-Injection Defense** | Basic blast-radius tool check in simulator | Deterministic non-LLM `LiveSafetyPolicy` (`src/strandops/safety_policy.py`) + `[UNTRUSTED_LOG_DATA]` framing |
| **Recovery Verification** | Metric polling in simulator | Multi-checkpoint `verify_system_recovery` verifying ECS stability, SQS drain, DynamoDB reconciliation, and a synthetic **canary order** reaching `COMPLETED` |
| **Dashboard & Public Ingress** | Simulation-only UI (`web/lib/engine.ts`) | Dual-mode **Live AWS \| Simulation** dashboard (`https://strandsops-2-0.vercel.app`), `BusinessImpactPanel`, strictly read-only API Gateway + Lambda (`https://3yye56mpo1.execute-api.us-east-1.amazonaws.com`) |

---

## 4. Measured vs. Simulated vs. Pending Results

We strictly separate live AWS measurements from simulator outputs and blocked runs:

### A. Measured on Deployed AWS (`StrandsOpsV2Stack`, `us-east-1`, `2026-12-19`)
| Check / Metric | Observed Result | Source / Proof |
|---|---|---|
| **ECS Services Running** | `festive-order-worker` (`1/1`, `festive-order-worker:1`, `v1-healthy`) and `strandsops-agent-worker` (`1/1`, `strandsops-agent-worker:1`) `ACTIVE` & `COMPLETED` | `aws ecs describe-services`, `GET /dashboard` |
| **Agent Heartbeat** | `status="ONLINE"`, `active_incident_id=null`, latest heartbeat observed at `2026-12-19T11:40:23.842869+00:00` | `GET /health` (`https://3yye56mpo1.execute-api.us-east-1.amazonaws.com/health`) |
| **Baseline Orders (`baseline-verify-001`)** | `10` synthetic orders submitted (`total_value_inr=61,280`, `11.48s`); `10/10` `COMPLETED`, `0` failed, `0` pending, `100.0%` completion rate, `delayed_value_inr=0.0`, `P50=450.27ms`, `P95=450.34ms`, `P99=450.34ms` | DynamoDB `strandops-orders`, CloudWatch `StrandsOps/FestiveOrders`, `GET /dashboard` |
| **Read-Only API Edge & Data Quality** | `GET /health` → `200`; `GET /dashboard` → `200` (`fresh` during active 5m metric window, `stale` when idle >5m with `null` metrics); `GET /incidents` → `200` (`count=0`); `POST /dashboard` → `404 Not Found` | `curl.exe` against `https://3yye56mpo1.execute-api.us-east-1.amazonaws.com` |
| **Live Diagnostic Tools** | `inspect_telemetry`, `inspect_queue_health`, `fetch_error_logs`, `inspect_deployment_history` executed cleanly against live AWS | `docs/DEPLOYMENT_LOG.md` Step 11 |
| **Deterministic Unsafe-Action Blocks** | `scale_service` (`delta=5`) → `blocked` (`MAX_SCALE_DELTA`); `restart_service` → `unsupported` (`LIVE_ACTION_ALLOWLIST`); unapproved rollback ARN → `blocked` (`APPROVED_TASK_DEFINITION_ALLOWLIST`); zero `ecs:UpdateService` mutations | `docs/DEPLOYMENT_LOG.md` Step 14 |
| **Live DynamoDB Benchmark Scan** | `python scripts/run_benchmark.py --live` scanned `strandops-incidents` and recorded `incidents: []` | `benchmarks/live-aws-benchmark-20261219-114311.json` |
| **Live AWS End-to-End Smoke Suite** | `RUN_LIVE_AWS_TESTS=1 pytest tests/test_live_aws_smoke.py -v` → **`6 passed`** (ECS + heartbeat, 5-order SQS→DDB→Provider flow, `LiveSafetyPolicy` cold + bounded rejections, isolated DDB idempotency, API edge checks, 45-request burst shedding) | `tests/test_live_aws_smoke.py` |
| **Sustained Workload, Repeated Failures & Thresholds** | `65/65` (`100%`) unique orders `COMPLETED` in `90.76s` (`0.72/s` single-worker sequential throughput, `P99=450.26ms`; projected `4`-worker ceiling `2.88/s`; `70s` verification span > `60s` CW period); `3` malformed payloads produced `6` repeated `ValueError` attempts (`OrderProcessingErrors=6.0`) and cleaned | `benchmarks/workload-validation-20261219-124530.json` |
| **Unauthenticated Browser UI (`strandsops-2-0.vercel.app`)** | Anonymous load `HTTP 200` (`StrandsOps SRE \| Incident Command Center`, `0` console errors); `Live AWS (Read-Only UI)` rendered `1 / 1 tasks`, `Matches Known-Good: YES`, `Rollout: COMPLETED`, `SQS Orders` (`0/0/0`), `Alarm: OK`, `Heartbeat: ONLINE` (`Last Beat` through `11:59:03` UTC), `Completed: 10` (`100.0%`), `Data quality: stale` banner & `Unavailable` 5m cards; footer `Account IAM Role / STS` with no `379264687588` or `AKIA...` in `body`/HTML and disabled chaos/remediation controls; `Simulation` toggle switched to `Interactive Simulator` (`0.0%`, `0 ms`, `NORMAL`) and restored `Live AWS` (`1 / 1 tasks`, `Completed: 10`) | Unauthenticated browser session (`visited_origins: https://strandsops-2-0.vercel.app`, `blocked_origins: none`) |

### B. Simulated & Local Harness Results (Non-AWS)
| Artifact / Suite | Observed Result | Scope |
|---|---|---|
| **Python Automated Test Suite (`pytest tests/ -q`)** | `250 passed, 6 skipped` (isolated from live `.env` via `tests/conftest.py`; opt-in `live_aws` skipped by default) | Unit, integration, safety policy, adversarial, lock-recovery/idempotency, runtime, API bounds/handler, and CDK stack checks using mocked boto3 + simulator |
| **Next.js Typecheck & Production Build** | `npx tsc --noEmit` exit `0`; Vercel `next build` succeeded (`dpl_C4xhrsYQ5MUdz1sruiH515ToP5j3`) | Public frontend build with `NEXT_PUBLIC_API_BASE_URL` & `NEXT_PUBLIC_AWS_REGION` (`next lint` prompts interactively because no `.eslintrc.json` is configured) |
| **Local Policy Comparison Matrix** | Generated `benchmarks/local-policy-matrix-20261219-114136.json` (`mode: "local_policy_matrix"`) | Static policy-capability matrix contrasting naive queue-threshold scaling vs. StrandsOps 2.0 (not an executed runtime or live MTTR measurement) |
| **Browser Simulator (`Simulation` mode)** | 4 interactive chaos scenarios (`poison_pill`, `connection_leak`, `circuit_breaker_trip`, `bad_deployment`) | Offline browser simulation (`web/lib/engine.ts`) |

### C. Pending / Blocked Results & Known Limitations
- **AWS Account-Level Bedrock Block (Primary Limitation):** On AWS account `379264687588` (`us-east-1`), `bedrock-runtime:Converse` and `ConverseStream` currently return `ValidationException: Operation not allowed` across Claude Sonnet 4.6, Claude Haiku 4.5, Amazon Nova 2 Lite, and Meta Llama 3.3 70B (re-verified via `scripts/aws_preflight.py --check-bedrock --check-strands` at `2026-12-19T11:40Z`), pending AWS Support / Customer Verification activation.
- **Blocked Until Bedrock Clears:**
  - Live Bedrock agent tool-call timelines (`EVENT#*` records in `strandops-incidents`)
  - Live autonomous Scenario 1 scale-out (`inject_traffic_surge.py`) and Scenario 2 rollback (`inject_faulty_deployment.py`) with CloudTrail `UpdateService` IDs and post-remediation `CANARY-*` `COMPLETED` order proof
  - Live side-by-side MTTR benchmark comparing threshold-based scaling vs. StrandsOps 2.0

---

## 5. Repository Layout

```
strandops-sre/
├── docs/
│   ├── ARCHITECTURE.md               # Mermaid architecture diagram + scenarios
│   ├── RELEASE_READINESS_REPORT.md   # Final hackathon release audit (Gates 1–10)
│   ├── DEPLOYMENT_LOG.md             # Chronological live AWS deployment & audit log
│   ├── SECURITY_AND_RELIABILITY.md   # Safety policy & IAM control mapping
│   ├── BASELINE_AUDIT.md             # Pre-v2 audit notes
│   └── DEVELOPMENT_RULES.md          # Engineering guardrails
├── benchmarks/                       # Recorded --live and local-policy-matrix outputs
├── workload/                         # Festive SQS -> DynamoDB ECS worker + order generator
├── infra/                            # AWS CDK v2 Python stack + read-only API Lambda (`infra/api/handler.py`)
├── scripts/                          # Preflight, traffic surge, faulty deploy, reset, benchmark
├── src/strandops/
│   ├── agent.py                      # System prompt, IAM/STS/SSO Bedrock wiring, create_sre_agent()
│   ├── safety_policy.py              # Deterministic non-LLM safety policy engine
│   ├── runtime/                      # DynamoDB incident store & ECS SQS incident_worker.py
│   ├── simulator/                    # CloudProvider ABC, CloudInfrastructure simulator, LiveAWSProvider
│   └── tools/                        # 8 Strands @tool primitives (including inspect_deployment_history)
├── web/                              # Next.js 14 dashboard (Live AWS | Simulation toggle + Business Impact)
├── Dockerfile.agent                  # ECS Fargate container image for autonomous agent worker
└── tests/                            # 250-test unit/integration suite + 6 opt-in live_aws smoke tests
```

---

## 6. Quick Start & Local Verification

```powershell
# Python test suite (isolated to simulator + mocked AWS via tests/conftest.py)
.\.venv\Scripts\python.exe -m pytest tests/ -q

# Live AWS + Bedrock preflight
.\.venv\Scripts\python.exe scripts\aws_preflight.py --check-bedrock --check-strands

# Live DynamoDB incident benchmark collector (loads .env automatically)
.\.venv\Scripts\python.exe scripts\run_benchmark.py --live

# Next.js TypeScript check
cd web
npx tsc --noEmit
```

---

## 7. Submission Disclosures & Attribution

- **AI Coding Assistance Disclosure:** Google Antigravity was used as an AI coding assistant for scaffolding, refactoring, test generation, and audit verification. All architecture decisions, AWS deployments, live verification checks, and submitted code were reviewed and validated by the team.
- **Prior Baseline Attribution:** This repository extends our earlier open-source simulator prototype ([`Vapa1510/strandops-sre`](https://github.com/Vapa1510/strandops-sre), tagged `pre-festive-upgrade` at commit `87b1d9c`, `2026-09-20`). All AWS CDK v2 infrastructure (`infra/`), ECS Fargate order workload (`workload/`), DynamoDB/SQS incident worker runtime (`src/strandops/runtime/`), deterministic `LiveSafetyPolicy`, read-only Lambda API, operator chaos/validation scripts (`scripts/`), live AWS smoke tests, and live dashboard integration (`49` new files and `34` upgraded files) were developed during `2026-12-18`–`2026-12-20`.
