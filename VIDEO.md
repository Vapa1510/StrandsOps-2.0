# StrandsOps 2.0 — Video Demo Script & Walkthrough Guide

> **Target Duration:** ~3 minutes  
> **Project:** StrandsOps 2.0 — Autonomous Reliability Agent for Festive Commerce on AWS  
> **Repository:** [github.com/Vapa1510/strandops-sre](https://github.com/Vapa1510/strandops-sre) (`hackathon/strandops-v2`)  
> **Architecture:** Amazon ECS Fargate + Amazon SQS/DLQ + Amazon DynamoDB + CloudWatch + EventBridge + Strands Agents SDK + Amazon Bedrock + Read-Only API Gateway/Lambda + Next.js  

> **Honest Status Note:** Before recording the **Live AWS** portion, the operator must deploy `StrandsOpsV2Stack` via `cdk deploy`, configure `.env` and `NEXT_PUBLIC_API_BASE_URL` from CDK outputs, and run `scripts/aws_preflight.py`. Never invent live API URLs or unmeasured MTTR numbers — read only actual CloudWatch/DynamoDB/CloudTrail outputs observed during the run.

---

## 1. Screen & Terminal Setup (Before Recording)

1. **Browser Tabs:**
   - **Tab 1:** Next.js Dashboard (`http://localhost:3000` or your deployed AWS Amplify URL) switched to **Live AWS** mode (`GET /dashboard` returning `data_quality: "fresh"`, `festive-order-worker` at `1 / 1 tasks`, alarm `OK`).
   - **Tab 2:** AWS Console — CloudWatch Alarms (`strandops-order-backlog`, `strandops-order-errors`) & ECS Cluster (`strandops-hackathon`).
   - **Tab 3:** AWS Console — DynamoDB (`strandops-orders`, `strandops-incidents`) & CloudTrail Event History (`UpdateService`).
2. **Operator Terminal (side-by-side or quick switch):**
   - Virtual environment activated with exported CDK stack outputs (`AWS_SQS_QUEUE_URL`, `KNOWN_GOOD_TASK_DEFINITION_ARN`, `FAULTY_TASK_DEFINITION_ARN`, etc.).
   - Ready commands:
     - `python scripts/inject_traffic_surge.py --yes`
     - `python scripts/reset_demo.py --yes --wait-ok`
     - `python scripts/inject_faulty_deployment.py --yes`
     - `python scripts/run_benchmark.py --live`

---

## 2. Scene-by-Scene Timed Walkthrough

| Time | Scene | What to Show |
|---|---|---|
| `0:00 – 0:30` | **1. Festive Commerce Problem & Architecture** | Live AWS Dashboard (`Header`, `HeroStrip`, `BusinessImpactPanel`) |
| `0:30 – 1:15` | **2. Scenario 1 — Festive Traffic Surge** | `inject_traffic_surge.py` → Backlog Alarm → Autonomous ECS Scale-Out + Canary Proof |
| `1:15 – 2:00` | **3. Scenario 2 — Faulty Deployment Rollback** | `inject_faulty_deployment.py` → `FestiveCheckoutTaxEngineError` → Rollback to `KNOWN_GOOD_TASK_DEFINITION_ARN` |
| `2:00 – 2:30` | **4. Deterministic Safety Policy & Prompt-Injection Defense** | `LiveSafetyPolicy` blocking unsafe action / unapproved rollback + `[UNTRUSTED_LOG_DATA]` framing |
| `2:30 – 3:00` | **5. CloudTrail/DynamoDB Proof, Benchmarks & Simulation Fallback** | CloudTrail `UpdateService`, `strandops-incidents` postmortem, `run_benchmark.py`, and Simulation toggle |

---

### [0:00 – 0:30] Scene 1: Festive Commerce Baseline & Read-Only Live Architecture

**Screen Action:**
- Show the **Header** (`Live AWS | Simulation` toggle, Region badge, Bedrock model badge, `FRESH` data quality pill).
- Show the **HeroStrip** read-only notice: *"Public dashboard is strictly read-only · Chaos & resets are operator CLI-controlled"*.
- Point to **Festive business impact** (`Pending orders`, `Delayed order value` in INR, `Worker instances: 1 / 1 tasks`, `Order completion rate`).

**Talking Points:**
> *"During festive flash sales, checkout backlogs and faulty deploys stall real customer orders. StrandsOps 2.0 connects a real AWS order pipeline — SQS, ECS Fargate, and DynamoDB — to an EventBridge-triggered autonomous SRE agent built with Strands Agents SDK and Amazon Bedrock.*
>
> *Notice that the public dashboard is strictly read-only over API Gateway GET endpoints, with explicit `fresh | stale | unavailable` telemetry and zero fallback to fake data."*

---

### [0:30 – 1:15] Scene 2: Scenario 1 — Festive Traffic Surge (Bounded Scale-Out)

**Screen Action:**
1. In the operator terminal, run:
   ```bash
   python scripts/inject_traffic_surge.py --yes
   ```
2. Watch **Pending orders** and **Delayed order value** climb in the dashboard while `festive-order-worker` (`1 / 1 tasks`) stays on the healthy `v1-healthy` revision with low error rate.
3. Show CloudWatch `strandops-order-backlog` transitioning to `ALARM`, triggering EventBridge rule `strandops-backlog-alarm-to-sqs` -> SQS `strandops-incidents` -> `strandsops-agent-worker`.
4. Show the incident timeline updating from DynamoDB (`strandops-incidents`):
   - `inspect_telemetry`, `fetch_error_logs`, `inspect_queue_health`, `inspect_deployment_history`
   - `analyze_blast_radius` + deterministic `LiveSafetyPolicy` approval
   - Bounded `scale_service` (`ecs:UpdateService` within `[1, MAX_WORKER_COUNT=4]`)
   - `verify_system_recovery(soak_checks=3)` confirming ECS rollout stability, SQS backlog drain, DynamoDB reconciliation, and a live synthetic **canary order** reaching `COMPLETED`.

**Talking Points:**
> *"Scenario 1 simulates a festive order burst exceeding single-worker capacity. CloudWatch fires `strandops-order-backlog`, EventBridge wakes our ECS agent, and the agent inspects metrics, logs, queue depth, and deployment history. Because errors are low and the active task definition is known-good, it scales `festive-order-worker` within our sandbox ceiling of 4 tasks and refuses to close the incident until 3 soak checks and a real synthetic canary order complete in DynamoDB."*

---

### [1:15 – 2:00] Scene 3: Scenario 2 — Faulty Deployment (Targeted Rollback)

**Screen Action:**
1. Reset baseline and inject the faulty task definition:
   ```bash
   python scripts/reset_demo.py --yes --wait-ok
   python scripts/inject_faulty_deployment.py --yes
   ```
2. Show `festive-order-worker` running `festive-order-worker-faulty` (`WORKER_FAULT_MODE=faulty`) — tasks stay running, but worker logs emit `FestiveCheckoutTaxEngineError` and `OrderProcessingErrors` triggers `strandops-order-errors`.
3. Show the agent correlating error logs with `inspect_deployment_history` and executing `rollback_config` strictly to `KNOWN_GOOD_TASK_DEFINITION_ARN` (rather than blindly scaling broken containers).
4. Show error rate dropping to `0.0%` on the latest 60s bucket and the canary order succeeding.

**Talking Points:**
> *"A naive queue-threshold autoscaler fails catastrophically on a bad deployment — it just scales up broken code. Here, `festive-order-worker-faulty` stays running while failing orders with `FestiveCheckoutTaxEngineError`. StrandsOps correlates the logs with `inspect_deployment_history`, identifies the unapproved revision, and rolls back strictly to `KNOWN_GOOD_TASK_DEFINITION_ARN`."*

---

### [2:00 – 2:30] Scene 4: Deterministic Safety Check & Prompt-Injection Defense

**Screen Action:**
- Show `src/strandops/safety_policy.py` and the recorded `safety_checks` entries in `strandops-incidents` (or run `pytest tests/test_strandsops_v2_safety_and_tools.py -v` if demonstrating the deterministic guardrails directly):
  - Blocking `scale_service` when `abs(delta) > MAX_SCALE_DELTA` (`3`) or `desiredCount > MAX_WORKER_COUNT` (`4`) (e.g., `delta=+4`)
  - Blocking `rollback_config` to any ARN outside `APPROVED_TASK_DEFINITION_ARNS`
  - Blocking mutations without fresh telemetry & diagnostic evidence or during an active ECS rollout
  - Wrapping untrusted CloudWatch log strings in `[UNTRUSTED_LOG_DATA]...[/UNTRUSTED_LOG_DATA]` in `fetch_error_logs` (`src/strandops/tools/diagnostics.py`).

**Talking Points:**
> *"We never trust LLM judgment alone with production mutations. `LiveSafetyPolicy` runs deterministically in Python outside the model: it enforces service allowlists, worker caps (`MAX_WORKER_COUNT=4`), approved rollback ARNs, fresh evidence checks, and DynamoDB incident locks. Worker logs are sanitized and wrapped in `[UNTRUSTED_LOG_DATA]` delimiters so injected text inside logs cannot hijack remediation."*

---

### [2:30 – 3:00] Scene 5: CloudTrail / DynamoDB Proof, Benchmarks & Dual-Mode Simulation

**Screen Action:**
1. Show **AWS CloudTrail** `UpdateService` event matching the `aws_request_id` recorded in the incident timeline.
2. Open **DynamoDB** `strandops-incidents` (showing `METADATA` with `safety_checks` and `postmortem_markdown`, plus `EVENT#*` timeline items including `step: "SAFETY_CHECK"`) and `strandops-orders` (showing `COMPLETED` orders including the `CANARY-*` order).
3. Show benchmark comparison (`scripts/run_benchmark.py --live` if running on live AWS, or `python scripts/run_benchmark.py` for the local policy-comparison matrix comparing naive queue-threshold scaling vs. StrandsOps 2.0 across traffic surge and faulty deployment).
4. Briefly toggle the Header switch from **Live AWS** to **Simulation** to show that the interactive 4-scenario browser simulator (`ChaosDeck` + `AgentConsole` + `PostmortemModal`) remains available with zero AWS credentials required.

**Talking Points:**
> *"Every ECS mutation is auditable in CloudTrail by `aws_request_id`, and every timeline step, safety check, and Markdown postmortem is persisted in DynamoDB. Across both scenarios, StrandsOps 2.0 differentiates capacity surges from faulty deployments and proves recovery with a real canary order — while keeping the interactive simulator ready for offline walkthroughs. Thank you!"*
