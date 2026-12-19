# StrandsOps 2.0 — Demo & Walkthrough Guide

## Deployed Surfaces

- **StrandsOps 2.0 Live Public Dashboard (Vercel):** [https://strandsops-2-0.vercel.app](https://strandsops-2-0.vercel.app) (defaults to **Live AWS** mode wired to API Gateway; includes a **Simulation** mode toggle)
- **StrandsOps 2.0 Read-Only AWS HTTP API (`us-east-1`):** [https://3yye56mpo1.execute-api.us-east-1.amazonaws.com](https://3yye56mpo1.execute-api.us-east-1.amazonaws.com)
  - `GET /health`
  - `GET /dashboard`
  - `GET /incidents`
- **StrandsOps 2.0 Repository:** [https://github.com/Vapa1510/StrandsOps-2.0](https://github.com/Vapa1510/StrandsOps-2.0) (`hackathon/strandops-v2`)
- **v1 Simulation Baseline (Separate Previous Demo):** [https://strandops-sre.vercel.app](https://strandops-sre.vercel.app) ([`Vapa1510/strandops-sre`](https://github.com/Vapa1510/strandops-sre))

---

## Current Live AWS Status (Audit Record `2026-12-19`)

- **Verified Live Today:** `StrandsOpsV2Stack` is deployed in `us-east-1`. `festive-order-worker` (`1/1` on `festive-order-worker:1`) and `strandsops-agent-worker` (`1/1`, heartbeat `ONLINE`) are running, `baseline-verify-001` processed `10/10` synthetic orders (`₹61,280`, `0%` errors, `450.34 ms` P99), read-only API Gateway endpoints return `200`, non-GET endpoints (`POST /dashboard`) are rejected (`404`), and Step 14 deterministic `LiveSafetyPolicy` blocks (`MAX_SCALE_DELTA`, `LIVE_ACTION_ALLOWLIST`, `APPROVED_TASK_DEFINITION_ALLOWLIST`) are verified.
- **Blocked Pending AWS Account Activation:** `bedrock-runtime:Converse` / `ConverseStream` currently returns `ValidationException: Operation not allowed` on AWS account `379264687588`. Consequently, live LLM agent incident remediation (Steps A.3 & A.4 below) cannot run until AWS Support unlocks Bedrock runtime on the account.

---

## Two Ways to Demonstrate StrandsOps 2.0

### A. Live AWS Autonomous Sandbox (`https://strandsops-2-0.vercel.app` in Live AWS Mode)
1. Open [https://strandsops-2-0.vercel.app](https://strandsops-2-0.vercel.app) in an unauthenticated browser — confirm **Live AWS** mode is active, `No public mutations` / read-only notice is shown, `festive-order-worker` shows `1 / 1 tasks`, and `baseline-verify-001` shows `10` completed orders (`100.0%` completion rate).
2. Confirm Bedrock readiness before running live chaos scenarios:
   ```bash
   python scripts/aws_preflight.py --check-bedrock --check-strands
   ```
3. **Scenario 1 — Festive Traffic Surge (once Bedrock is active):**
   ```bash
   python scripts/inject_traffic_surge.py --yes
   ```
   - Watch SQS backlog climb → CloudWatch alarm `strandops-order-backlog` enters `ALARM` → EventBridge routes to `strandops-incidents` → `strandsops-agent-worker` inspects telemetry, logs, queue, and deployment history → scales worker within `[1, 4]` → verifies 3 soak checkpoints + synthetic `CANARY-*` order → writes postmortem to DynamoDB.
4. **Scenario 2 — Faulty Deployment Rollback (once Bedrock is active):**
   ```bash
   python scripts/reset_demo.py --yes --wait-ok
   python scripts/inject_faulty_deployment.py --yes
   ```
   - Worker logs `FestiveCheckoutTaxEngineError` while running → EventBridge triggers `strandsops-agent-worker` → agent correlates error logs with non-known-good task definition → rolls back strictly to `KNOWN_GOOD_TASK_DEFINITION_ARN` → canary order succeeds → postmortem persisted.
5. **Reset Sandbox:**
   ```bash
   python scripts/reset_demo.py --yes --wait-ok
   ```

### B. Interactive Simulation Mode (Works Offline & Without Bedrock)
1. Toggle the Header switch on [https://strandsops-2-0.vercel.app](https://strandsops-2-0.vercel.app) to **Simulation** (or run locally with `CLOUD_BACKEND=simulator`).
2. Stage any of the 4 simulated outages in `Chaos lab`, click **Run triage**, inspect the 5-step trace, and open the generated Markdown postmortem.
3. Local Python CLI/Streamlit simulation paths remain available:
   ```bash
   streamlit run src/strandops/web.py
   python -m strandops.cli
   ```
