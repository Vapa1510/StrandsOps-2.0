# StrandsOps 2.0

**AWS-Native Autonomous Reliability Agent for Festive Commerce**

Built with the [Strands Agents SDK](https://strandsagents.com), **Amazon Bedrock**, **Amazon ECS Fargate**, **Amazon SQS + DLQ**, **Amazon DynamoDB**, **Amazon CloudWatch**, **Amazon EventBridge**, and **AWS CDK v2**.

| Surface / Resource | Details |
|---|---|
| **Source** | [github.com/Vapa1510/strandops-sre](https://github.com/Vapa1510/strandops-sre) (`hackathon/strandops-v2`) |
| **Next.js Simulation Demo (v1 baseline)** | [https://strandops-sre.vercel.app](https://strandops-sre.vercel.app) |
| **Architecture & Security Docs** | [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) · [`docs/SECURITY_AND_RELIABILITY.md`](docs/SECURITY_AND_RELIABILITY.md) · [`docs/DEVELOPMENT_RULES.md`](docs/DEVELOPMENT_RULES.md) |

---

## 1. What StrandsOps 2.0 Does

During Indian festive commerce flash sales, checkout backlogs and bad deployments stall real customer orders. StrandsOps 2.0 connects a real AWS order-processing pipeline directly to an EventBridge-triggered autonomous SRE agent:

```
Order Generator ──▶ SQS (strandops-festive-orders) ──▶ ECS Fargate (festive-order-worker)
                                                               │
                                          ┌────────────────────┴───────────────────┐
                                          ▼                                        ▼
                                DynamoDB (strandops-orders)           CloudWatch Logs & Metrics
                                                                                   │
                                                                                   ▼ (Alarm ALARM)
                                                                        EventBridge Rule ──▶ SQS (strandops-incidents)
                                                                                                   │
                                                                                                   ▼
                                                                                     ECS Fargate: StrandsOps Agent
                                                                                     (Bedrock + Strands + Safety Policy)
                                                                                                   │
                                                                                                   ▼ (Read-Only HTTP API)
                                                                                     Next.js Dashboard (Live AWS | Simulation)
```

### Two Canonical Live Failure Scenarios
1. **Festive Traffic Surge (`scripts/inject_traffic_surge.py`)** — Burst order rate exceeds 1-worker throughput while error rate stays low and the known-good task definition is active. StrandsOps scales `festive-order-worker` within bounded sandbox limits (`[1, MAX_WORKER_COUNT=4]`).
2. **Faulty Deployment (`scripts/inject_faulty_deployment.py`)** — Rolls out `festive-order-worker-faulty` (`WORKER_FAULT_MODE=faulty`). Workers stay running while logging `FestiveCheckoutTaxEngineError` and failing orders. StrandsOps inspects logs and `inspect_deployment_history`, then rolls back strictly to `KNOWN_GOOD_TASK_DEFINITION_ARN`.

---

## 2. Key Guardrails & Reliability Guarantees

- **No Fabricated Telemetry:** `LiveAWSProvider` (`src/strandops/simulator/aws_provider.py`) and the read-only API (`infra/api/handler.py`) report explicit `data_quality` (`fresh | stale | unavailable`) and `null` on missing metrics.
- **No Silent Fallback to Simulation:** Live AWS mode never falls back to the in-memory simulator on error.
- **Deterministic Non-LLM Safety Policy (`src/strandops/safety_policy.py`):** Enforces service/cluster allowlists, `MAX_WORKER_COUNT=4`, `MAX_SCALE_DELTA=3`, `APPROVED_TASK_DEFINITION_ARNS`, fresh diagnostic evidence checks, and active rollout / DynamoDB incident locks outside the LLM.
- **Prompt-Injection Defense:** Worker logs are stripped of control characters, truncated, and wrapped in `[UNTRUSTED_LOG_DATA]...[/UNTRUSTED_LOG_DATA]`.
- **Business-Level Recovery Proof (`verify_system_recovery`):** Verifies ECS rollout stability, SQS backlog draining, DynamoDB order reconciliation, and a live synthetic **canary order** reaching `COMPLETED` before closing an incident.
- **Strictly Read-Only Public HTTP API:** API Gateway + Lambda exposes only `GET /health`, `GET /dashboard`, `GET /incidents`, `GET /incidents/{id}`, and `GET /incidents/{id}/postmortem`.

---

## 3. Contribution Table (Previous Submission vs. StrandsOps 2.0)

| Area | Previous submission (v1 baseline) | New submission (StrandsOps 2.0) |
|---|---|---|
| **Target Workload** | In-memory Python simulator & browser simulation only | Real festive checkout pipeline (`workload/`): SQS (`strandops-festive-orders`) → ECS Fargate (`festive-order-worker`) → DynamoDB (`strandops-orders`) + CloudWatch EMF metrics |
| **AWS Telemetry & Actions** | `LiveAWSProvider` returned fabricated healthy defaults on error and stubbed remediation methods returning `"status": "success"` | Real boto3 ECS, SQS, CloudWatch Metrics/Logs/Alarms, and DynamoDB queries with explicit `data_quality` (`fresh` / `stale` / `unavailable`) and `null` on missing metrics; zero silent fallback to simulator |
| **Autonomous Triggering** | Manual chat / Streamlit / CLI invocation | CloudWatch Alarms (`strandops-order-backlog`, `strandops-order-errors`) → EventBridge Rule (`strandops-backlog-alarm-to-sqs`) → SQS (`strandops-incidents`) → ECS Fargate `strandsops-agent-worker` (`src/strandops/runtime/`) |
| **Infrastructure as Code** | None (manual / simulated setup) | Complete AWS CDK v2 Python stack (`infra/stack.py`) with public-subnet VPC (zero NAT cost), least-privilege IAM roles, SQS + DLQs, DynamoDB tables + GSIs, ECS services, and API Gateway + Lambda |
| **Safety & Prompt-Injection Defense** | Basic blast-radius tool check in simulator | Deterministic non-LLM `LiveSafetyPolicy` (`src/strandops/safety_policy.py`) enforcing allowlists, `MAX_WORKER_COUNT=4`, `APPROVED_TASK_DEFINITION_ARNS`, fresh evidence checks, DynamoDB locks, and `[UNTRUSTED_LOG_DATA]` framing |
| **Recovery Verification** | Metric polling in simulator | Multi-checkpoint `verify_system_recovery` verifying ECS rollout stability, SQS drain trend, DynamoDB order reconciliation, and a live synthetic **canary order** reaching `COMPLETED` |
| **Dashboard & Hosting** | Local-only Next.js simulator UI (`web/lib/engine.ts`) | Dual-mode **Live AWS \| Simulation** Next.js dashboard (`web/`) with `BusinessImpactPanel`, read-only Lambda backend (`infra/api/handler.py`), and `amplify.yml`; simulator mode preserved intact |
| **Credentials, Scripts & Docs** | Hardcoded demo account ID fallback | Standard IAM / STS / SSO boto3 chain (`agent.py`), `scripts/` (`aws_preflight.py`, chaos injectors, `reset_demo.py`, `run_benchmark.py`), `docs/ARCHITECTURE.md`, `docs/SECURITY_AND_RELIABILITY.md` |

---

## 4. Engineering Ownership Table

| AWS provides (Managed Primitives) | Your team develops (StrandsOps 2.0 Engineering) |
|---|---|
| **Amazon ECS Fargate** container runtime & task scheduling | Festive order worker (`workload/worker.py`) with idempotent conditional DynamoDB writes, visibility extension, and fault injection mode + Agent container (`Dockerfile.agent`) |
| **Amazon SQS + DLQ** durable message queueing & redrive | Order producer (`workload/order_generator.py`), agent SQS poll loop + heartbeat visibility extender (`src/strandops/runtime/incident_worker.py`) |
| **Amazon DynamoDB** serverless tables & GSIs | Order lifecycle schema (`strandops-orders`), incident state machine, conditional distributed locks, EventBridge idempotency keys, and postmortem persistence (`IncidentStore`) |
| **Amazon CloudWatch & EventBridge** alarms, log storage, and event routing | Structured JSON / EMF logging, alarm threshold & EventBridge pattern design (`infra/stack.py`), and `LiveAWSProvider` metric/log extraction (`aws_provider.py`) |
| **Amazon Bedrock & Strands Agents SDK** foundation model inference & agent loop | SRE system prompt, 8 typed operational `@tool` primitives (including `inspect_deployment_history`), prompt-injection sanitization, and deterministic `LiveSafetyPolicy` |
| **Amazon API Gateway HTTP API & AWS Lambda** serverless HTTPS ingress | Strictly read-only GET API (`infra/api/handler.py`), CORS/throttling config, and Next.js **Live AWS \| Simulation** dashboard (`web/`) |
| **AWS CDK v2 & IAM / STS** CloudFormation provisioning & identity federation | Full CDK stack (`infra/stack.py`), least-privilege IAM scoping, operator preflight/chaos/reset/benchmark scripts (`scripts/`), and automated mocked-AWS + simulator test suite (`tests/`) |

---

## 5. Verification & Deployment Status

| Check / Milestone | Status | Notes |
|---|---|---|
| **Python Automated Test Suite (`pytest tests/ -v`)** | Verified locally | All 216 unit, integration, safety, adversarial, runtime, and read-only API tests pass (mocked boto3 + in-memory simulator) |
| **Next.js TypeScript & Production Build** | Verified locally | `npx tsc --noEmit` and `npm run build` succeed cleanly (`eslint` is not bundled in `web/package.json`) |
| **CDK Stack Definition (`infra/stack.py`)** | Validated structurally | AST/token validation passes in tests; `cdk synth` requires `aws-cdk-lib` / `cdk` CLI in operator environment |
| **Live AWS Deployment (`cdk deploy`)** | **Pending operator approval** | Not yet provisioned to a live AWS account from this workspace |
| **Live CloudTrail `UpdateService` & DynamoDB Proof** | **Pending live deployment** | Generated after operator runs `cdk deploy` and `scripts/inject_*.py` |
| **Live AWS MTTR Benchmarks (`run_benchmark.py --live`)** | **Pending live execution** | Local policy-comparison matrix is implemented; live MTTR measurements require deployed AWS stack |

---

## 6. Repository Layout

```
strandops-sre/
├── docs/
│   ├── BASELINE_AUDIT.md
│   ├── IMPLEMENTATION_PLAN.md
│   ├── DEVELOPMENT_RULES.md
│   ├── ARCHITECTURE.md
│   └── SECURITY_AND_RELIABILITY.md
├── workload/                    # Festive SQS -> DynamoDB ECS worker + order generator + Dockerfile
├── infra/                       # AWS CDK v2 Python stack + read-only API Lambda (`infra/api/handler.py`)
├── scripts/                     # Preflight, traffic surge, faulty deploy, trigger, reset, benchmark
├── src/strandops/
│   ├── agent.py                 # System prompt, IAM/STS/SSO Bedrock wiring, create_sre_agent()
│   ├── safety_policy.py         # Deterministic non-LLM safety policy engine
│   ├── runtime/                 # DynamoDB incident store & ECS SQS incident_worker.py
│   ├── simulator/               # CloudProvider ABC, CloudInfrastructure simulator, LiveAWSProvider
│   └── tools/                   # 8 Strands @tool primitives (including inspect_deployment_history)
├── web/                         # Next.js 14 dashboard (Live AWS | Simulation toggle + Business Impact)
├── Dockerfile.agent             # ECS Fargate container image for autonomous agent worker
├── amplify.yml                  # AWS Amplify monorepo build spec (appRoot: web)
└── tests/                       # Comprehensive unit & integration test suite
```

---

## 7. Quick Start & Local Verification

### Python Suite & Preflight
```bash
python -m venv .venv
.venv\Scripts\activate
pip install -e ".[web,dev]"
cp .env.example .env

# Run full automated test suite (mocked AWS + simulator regression)
python -m pytest tests/ -v

# Validate local tools, STS identity, and optional Bedrock Converse / Strands round-trip
python scripts/aws_preflight.py
```

### Next.js Dashboard
```bash
cd web
npm install
npx tsc --noEmit
npm run build
npm run dev
```

### CDK Synthesis (No Cloud Mutations)
```bash
cd infra
pip install -r requirements.txt
cdk synth
```
*(Deployment to live AWS requires explicit operator review of `cdk diff` and approval before running `cdk deploy`.)*
