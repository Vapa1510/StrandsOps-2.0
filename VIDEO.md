# StrandsOps 2.0 — 3-Minute Demonstration Script & Walkthrough Guide

> **Target Duration:** 3:00  
> **Project:** StrandsOps 2.0 — Autonomous Reliability Agent for Festive Commerce on AWS  
> **Repository:** [https://github.com/Vapa1510/StrandsOps-2.0](https://github.com/Vapa1510/StrandsOps-2.0) (`hackathon/strandops-v2`)  
> **Public Dashboard (v2):** [https://strandsops-2-0.vercel.app](https://strandsops-2-0.vercel.app)  
> **Read-Only AWS API (`us-east-1`):** [https://3yye56mpo1.execute-api.us-east-1.amazonaws.com](https://3yye56mpo1.execute-api.us-east-1.amazonaws.com)  
> **Previous v1 Simulation Baseline:** [https://strandops-sre.vercel.app](https://strandops-sre.vercel.app) ([`Vapa1510/strandops-sre`](https://github.com/Vapa1510/strandops-sre))

> **Truthfulness Note:** As of the `2026-12-19` release audit, live AWS infrastructure (`StrandsOpsV2Stack`), `10/10` baseline orders (`baseline-verify-001`), read-only API Gateway endpoints, deterministic `LiveSafetyPolicy` blocks, and the `ONLINE` ECS agent heartbeat are verified live. However, `bedrock-runtime:Converse` / `ConverseStream` currently returns `ValidationException: Operation not allowed` on AWS account `379264687588`. During the demo, state clearly what is measured live vs. demonstrated in the interactive **Simulation** mode (or run the live chaos scenarios only after AWS Support clears Bedrock).

---

## Pre-Recording Setup

1. **Tab 1:** [https://strandsops-2-0.vercel.app](https://strandsops-2-0.vercel.app) in **Live AWS** mode (unauthenticated browser, read-only banner visible, `festive-order-worker 1/1`, `baseline-verify-001` `10` completed orders, `100.0%` completion rate).
2. **Tab 2:** Raw JSON check in browser/terminal (`GET https://3yye56mpo1.execute-api.us-east-1.amazonaws.com/health` showing `agent_heartbeat.status: "ONLINE"` and `read_only: true`).
3. **Tab 3:** [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) Mermaid diagram + AWS Console (`strandops-hackathon` ECS cluster, `strandops-orders`, `strandops-incidents`).
4. **Terminal (optional for live Bedrock run after account unlock):**
   - `python scripts/aws_preflight.py --check-bedrock --check-strands`
   - `python scripts/inject_traffic_surge.py --yes` / `python scripts/inject_faulty_deployment.py --yes`

---

## 3-Minute Timed Script

| Time | Segment | Focus |
|---|---|---|
| `0:00 – 0:35` | **1. Problem & Live Read-Only Architecture** | Real AWS pipeline vs. v1 simulator; `strandsops-2-0.vercel.app` reading `3yye56mpo1` |
| `0:35 – 1:15` | **2. Deployed AWS Baseline & Honest Telemetry** | `10/10` `baseline-verify-001` orders, `ONLINE` agent heartbeat, explicit `fresh`/`stale` contract, `POST` rejection |
| `1:15 – 2:00` | **3. Deterministic Safety Policy & Prompt-Injection Defense** | `LiveSafetyPolicy` blocking `delta=5`, `restart_service`, unapproved ARNs + `[UNTRUSTED_LOG_DATA]` |
| `2:00 – 2:40` | **4. Two Canonical Scenarios & Simulation Walkthrough** | Traffic Surge vs. Faulty Deploy differentiation; interactive **Simulation** toggle walkthrough |
| `2:40 – 3:00` | **5. Benchmarks, Limitations & Close** | Measured vs. local policy matrix vs. Bedrock account blocker |

---

### `[0:00 – 0:35]` 1. Problem & Live Read-Only Architecture
**Show:** `https://strandsops-2-0.vercel.app` (Live AWS mode) and `docs/ARCHITECTURE.md` Mermaid diagram.  
**Say:**
> *"During festive flash sales, checkout queues back up and faulty releases stall real orders. In StrandsOps 2.0, we moved beyond our v1 browser simulator (`strandops-sre.vercel.app`) to a real AWS CDK v2 architecture in `us-east-1`: SQS (`strandops-festive-orders`), ECS Fargate (`festive-order-worker`), DynamoDB (`strandops-orders`), CloudWatch alarms, EventBridge, and a dedicated ECS agent worker (`strandsops-agent-worker`).*
>
> *This public dashboard at `strandsops-2-0.vercel.app` is strictly read-only — it reads live AWS state over API Gateway GET endpoints with chaos and manual mutations disabled on the public UI."*

### `[0:35 – 1:15]` 2. Deployed AWS Baseline & Honest Telemetry
**Show:** `BusinessImpactPanel`, `HeroStrip`, and `GET /health` JSON response.  
**Say:**
> *"Here is our live AWS stack: `festive-order-worker` is running `1/1` tasks on `festive-order-worker:1`, and our agent worker heartbeat in DynamoDB is `ONLINE`. In our `baseline-verify-001` run, 10 out of 10 synthetic festive orders—totaling ₹61,280—processed end-to-end with 0 errors and a 450 ms P99 latency.*
>
> *Notice a core reliability rule: when no orders flow in the trailing 5-minute window, our API reports `data_quality: stale` and `null` metrics rather than fabricating fake healthy numbers, and non-GET requests like `POST /dashboard` are rejected at API Gateway."*

### `[1:15 – 2:00]` 3. Deterministic Safety Policy & Prompt-Injection Defense
**Show:** `src/strandops/safety_policy.py` and Step 14 live verification results (`docs/DEPLOYMENT_LOG.md`).  
**Say:**
> *"We never rely on LLM judgment alone for production mutations. `LiveSafetyPolicy` runs deterministically in Python outside the model. On our live AWS sandbox, we verified it blocks an out-of-bounds scale (`delta=5` against `MAX_SCALE_DELTA=3`), rejects disabled actions like `restart_service`, and blocks rollbacks to any unapproved task definition ARN — with zero `ecs:UpdateService` calls executed. Worker logs are also sanitized and wrapped in `[UNTRUSTED_LOG_DATA]` delimiters to block log-borne prompt injection."*

### `[2:00 – 2:40]` 4. Two Canonical Scenarios & Interactive Simulation
**Show:** Toggle Header from **Live AWS** to **Simulation**, stage `Bad Rate-Limit Deploy` (or `SQS Poison Pill`), click **Run triage**, and open the generated Postmortem.  
**Say:**
> *"StrandsOps 2.0 separates capacity surges from faulty deployments: naive queue-threshold autoscalers blindly scale up broken code on a bad release, whereas StrandsOps correlates error logs with `inspect_deployment_history` to roll back to `KNOWN_GOOD_TASK_DEFINITION_ARN` and requires 3 soak checks plus a synthetic canary order before closing.*
>
> *While our AWS account awaits Bedrock runtime clearance, the preserved **Simulation** toggle lets anyone test the full triage loop and postmortem generation interactively in the browser."*

### `[2:40 – 3:00]` 5. Benchmarks, Honest Status & Close
**Show:** `README.md` Measured vs. Simulated vs. Pending table and `benchmarks/` files.  
**Say:**
> *"To summarize honestly: our CDK stack, ECS services, 10/10 order pipeline, read-only API, 246 automated tests, and deterministic safety blocks are all verified. Live Bedrock inference (`Converse` / `ConverseStream`) currently returns `ValidationException: Operation not allowed` on account `379264687588`, so live autonomous scenario MTTR runs remain pending AWS Support clearance. Thank you!"*
