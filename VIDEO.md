# StrandsOps 2.0 — Tight 2:20 Script (Leaves Room Up to 3:00 Real Time)

> **Spoken Length:** ~270 words (~2:20 baseline → **2:40–3:00 real time** with clicks and pauses)  
> **Tabs Open (in order):**
> 1. **Tab 1:** [https://strandsops-2-0.vercel.app](https://strandsops-2-0.vercel.app) (**Live AWS** mode, **`FRESH`**)
> 2. **Tab 2:** [https://3yye56mpo1.execute-api.us-east-1.amazonaws.com/dashboard](https://3yye56mpo1.execute-api.us-east-1.amazonaws.com/dashboard) (raw live JSON)
> 3. **Tab 3:** [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) on GitHub (system diagram)

---

## Core Project Highlights to Emphasize
1. **Real AWS Infrastructure (Not a Mock):** AWS CDK v2 deploys SQS, ECS Fargate order workers, DynamoDB, CloudWatch Alarms, EventBridge, a dedicated ECS agent worker, and a read-only API Gateway + Lambda.
2. **Honest Telemetry:** Never fakes healthy numbers when idle—transitions cleanly between `fresh` and `stale`.
3. **Deterministic Safety Outside the LLM:** `LiveSafetyPolicy` enforces scaling caps (`1–4`), approved rollback revisions, read-only public ingress, and log sanitization against prompt injection.
4. **Business-Level Recovery:** Distinguishes capacity surges from faulty deployments and requires soak checks + a live canary order before closing an incident.

---

## Paced Script (~270 Words)

### `[0:00 – 0:25]` 1. Hook & What It Is *(Tab 1 — Live AWS)*
> *"During festive flash sales, checkout spikes and bad deployments look identical from an alert—and small teams don't have an on-call SRE to tell them apart at 2 AM.*
>
> ***StrandsOps 2.0** is an AWS-native reliability agent that diagnoses root cause, fixes infrastructure inside strict safety rules, and verifies customer orders are actually succeeding again."*

### `[0:25 – 1:00]` 2. Live AWS Proof *(Tab 1 → Tab 3 diagram → Tab 2 JSON)*
> *"Everything you see here is running live on AWS in `us-east-1`.*
>
> *[Glance at Tab 3]* Orders flow through SQS into ECS Fargate workers, DynamoDB, and CloudWatch, with EventBridge triggering our agent worker.*
>
> *[Back to Tab 1]* Right now live festive orders are flowing: status is **`FRESH`**, errors are **`0%`**, P99 latency is **`450 milliseconds`**, order completion is **`100%`**, and the agent heartbeat is **`ONLINE`**. *[Glance at Tab 2]* And if traffic stops for five minutes, our API honestly switches to `stale` instead of faking numbers."*

### `[1:00 – 1:30]` 3. Safety Guardrails *(Tab 1 Read-Only Locks)*
> *"We never trust an AI prompt alone with production. This public dashboard is strictly read-only—all chaos and mutation buttons are locked, and API Gateway rejects any non-GET requests.*
>
> *In the backend, a deterministic Python safety policy caps scaling between 1 and 4 tasks, restricts rollbacks to our verified known-good image, and strips prompt-injection strings from logs."*

### `[1:30 – 2:10]` 4. Agent Triage Demo *(Tab 1 → Click `Simulation`)*
> *"One quick note: our AWS account (`379264687588`) currently has an Amazon Bedrock `Operation not allowed` hold pending AWS Support clearance—so let's switch to **Simulation** mode to see the 5-step diagnosis loop.*
>
> *Let's trigger **`Bad Rate-Limit Deploy`** and click **Run triage**. Instead of blindly scaling up broken containers like a simple threshold alarm, StrandsOps correlates error logs with deployment history, rolls back cleanly, runs recovery verification, and generates this postmortem."*

### `[2:10 – 2:20]` 5. Close *(Click back to `Live AWS`)*
> *"That's StrandsOps 2.0—deployed on AWS, verified with `250` unit tests and `6` live AWS smoke tests, and ready for live Bedrock inference once AWS unlocks the account. Thanks for watching!"*
