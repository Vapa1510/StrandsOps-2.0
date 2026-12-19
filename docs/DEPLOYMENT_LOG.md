# StrandsOps 2.0 — Live AWS Deployment & Verification Log

Target AWS Account: `379264687588` (`arn:aws:iam::379264687588:user/Strands_ops`)  
Target Region: `us-east-1`  
Stack: `StrandsOpsV2Stack` (`Project=StrandsOpsV2`, `Environment=HackathonSandbox`)

---

## Chronological Execution Record

### Steps 1–2: Identity, Tools & Bedrock Preflight
- **Command:** `.\.venv\Scripts\python.exe scripts\aws_preflight.py --check-bedrock --check-strands`
- **Result:**
  - Local tools verified: Python `3.14.3`, Node `v24.14.1`, npm `11.11.0`, Docker `29.4.3`, AWS CLI `2.36.25`, CDK `2.1151.0`.
  - Identity authenticated: `arn:aws:iam::379264687588:user/Strands_ops` (`us-east-1`).
  - ECS / SQS / DynamoDB access confirmed (`aws ecs list-clusters`, `aws sqs list-queues`, `aws dynamodb list-tables` succeeded).
  - **Unresolved Blocker (Bedrock Inference):** `bedrock-runtime:Converse` / `ConverseStream` returned `ValidationException: Operation not allowed` for both `us.anthropic.claude-sonnet-4-6` and `us.amazon.nova-2-lite-v1:0` even though `aws bedrock list-inference-profiles` shows active profiles. Pending AWS Support / Customer Verification clearance on account `379264687588`.

### Steps 3–5: CDK Synth, Docker Asset Staging Fix & Diff
- **Issue Resolved:** Interrupted earlier CDK runs left deep nested paths inside `infra/cdk.out` exceeding Windows `MAX_PATH` (`260` chars), causing `open Dockerfile: no such file or directory` on deploy. Cleaned `infra/cdk.out` via `robocopy /MIR`, added `.dockerignore` and `workload/.dockerignore`, and isolated CDK output directory to `$env:TEMP\strandops-cdk.out`.
- **Commands:**
  - `cdk synth --app "..\.venv\Scripts\python.exe app.py" --output "$env:TEMP\strandops-cdk.out"` → Exit `0`
  - `cdk diff --app "..\.venv\Scripts\python.exe app.py"` → `Number of stacks with differences: 1`

### Step 6: CDK Bootstrap & Deploy
- **Bootstrap:** `cdk bootstrap --app "..\.venv\Scripts\python.exe app.py"` → `✅ Environment aws://379264687588/us-east-1 bootstrapped.`
- **Deploy:** `$env:CORS_ALLOWED_ORIGINS = "https://strandsops-2-0.vercel.app"; cdk deploy --app "..\.venv\Scripts\python.exe app.py" --output "$env:TEMP\strandops-cdk.out" --outputs-file ..\cdk-outputs.json`
- **Deployed Outputs (`cdk-outputs.json`):**
  - `ClusterName`: `strandops-hackathon`
  - `WorkerServiceName`: `festive-order-worker`
  - `OrdersQueueUrl`: `https://sqs.us-east-1.amazonaws.com/379264687588/strandops-festive-orders`
  - `OrdersDlqUrl`: `https://sqs.us-east-1.amazonaws.com/379264687588/strandops-festive-orders-dlq`
  - `IncidentsQueueUrl`: `https://sqs.us-east-1.amazonaws.com/379264687588/strandops-incidents`
  - `OrdersTableName`: `strandops-orders`
  - `IncidentsTableName`: `strandops-incidents`
  - `WorkerLogGroupName`: `/strandops/order-worker`
  - `AgentLogGroupName`: `/strandops/agent-worker`
  - `KnownGoodTaskDefinitionArn`: `arn:aws:ecs:us-east-1:379264687588:task-definition/festive-order-worker:1`
  - `FaultyTaskDefinitionArn`: `arn:aws:ecs:us-east-1:379264687588:task-definition/festive-order-worker-faulty:1`
  - `AlarmName`: `strandops-order-backlog`
  - `ErrorAlarmName`: `strandops-order-errors`
  - `ReadOnlyApiBaseUrl`: `https://3yye56mpo1.execute-api.us-east-1.amazonaws.com`

### Step 7: Local Environment Configuration
- Updated gitignored `.env` from `cdk-outputs.json` (`CLOUD_BACKEND=aws`, `MODEL_PROVIDER=bedrock`, `BEDROCK_MODEL_ID=us.anthropic.claude-sonnet-4-6`, `BEDROCK_TRIAGE_MODEL_ID=us.anthropic.claude-haiku-4-5-20251001-v1:0`, `MAX_WORKER_COUNT=4`, `MIN_WORKER_COUNT=1`, `MAX_SCALE_DELTA=3`, and all stack resource URLs/ARNs/names) while preserving existing `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.

### Step 8: Confirm Both ECS Services Running & Agent Heartbeat
- **Verified (`2026-12-19T11:12Z`):**
  - `festive-order-worker`: `ACTIVE`, `desiredCount=1`, `runningCount=1`, `pendingCount=0`, `rolloutState=COMPLETED` (`festive-order-worker:1`, task `7a5326363ce049c283e88c15c2616679`).
  - `strandsops-agent-worker`: `ACTIVE`, `desiredCount=1`, `runningCount=1`, `pendingCount=0`, `rolloutState=COMPLETED` (`strandsops-agent-worker:1`, task `fb4597cd26894edc8077ecacb608db37`).
  - DynamoDB `strandops-incidents` `SYSTEM#HEARTBEAT` / `AGENT`: `status="ONLINE"`, `details="Polling strandops-incidents"`, `timestamp="2026-12-19T11:12:13.852531+00:00"`.

### Step 9: 10 Synthetic Orders End-to-End (Baseline Workload)
- **Command:** `submit_orders(..., count=10, rate_per_sec=2.0, run_id='baseline-verify-001')` (`2026-12-19T11:13Z`)
- **Result:**
  - Submitted `10` orders (`total_value_inr=61280`, `elapsed_seconds=11.48`).
  - DynamoDB `strandops-orders` (`run_id-index` for `baseline-verify-001`): `10` unique `order_id`s, all `status="COMPLETED"`, `worker_revision="v1-healthy"`.
  - SQS `strandops-festive-orders`: `ApproximateNumberOfMessages=0`, `ApproximateNumberOfMessagesNotVisible=0`.
  - CloudWatch `/strandops/order-worker` (`worker/OrderWorkerContainer/7a5326363ce049c283e88c15c2616679`): structured JSON `INFO` logs confirmed.

### Step 10: Verify Read-Only API Gateway Endpoints
- **Endpoint:** `https://3yye56mpo1.execute-api.us-east-1.amazonaws.com` (`2026-12-19T11:15Z`)
- **Results:**
  - `GET /health` → HTTP `200`, `read_only=true`, `mode="aws-live"`, `agent_heartbeat.status="ONLINE"`.
  - `GET /dashboard` → HTTP `200`, `data_quality="fresh"`, `reasons=[]`, `ecs.running_count=1`, `ecs.matches_known_good=true`, `sqs.approximate_messages_visible=0`, `dlq_count=0`, `metrics.orders_processed_5m=10`, `order_errors_5m=0`, `error_rate_pct=0.0`, `p50_latency_ms=450.27`, `p95_latency_ms=450.34`, `p99_latency_ms=450.34`, `orders={"scope":"run","run_id":"baseline-verify-001","completed":10,"failed":0,"total":10,"completion_rate_pct":100.0}`, `alarm.state="OK"`.
  - `GET /incidents` → HTTP `200`, `read_only=true`, `count=0`.

### Step 11 (Partial — Tool Layer Verified, Bedrock Blocked)
- **Live Read-Only Tools Verified (`2026-12-19T11:17Z`):**
  - `inspect_telemetry('festive-order-worker')`: `status="ok"`, `data_quality="fresh"`.
  - `inspect_queue_health('strandops-festive-orders')`: `approximate_messages_visible=0`.
  - `fetch_error_logs('festive-order-worker')`: `total_logs=0`.
  - `inspect_deployment_history('festive-order-worker')`: `active_task_definition="arn:aws:ecs:us-east-1:379264687588:task-definition/festive-order-worker:1"`, `matches_known_good=true`.
- **Bedrock Blocker Confirmed Across All Model Families:**
  - `us.anthropic.claude-sonnet-4-6`, `us.anthropic.claude-haiku-4-5-20251001-v1:0`, `us.amazon.nova-2-lite-v1:0`, and `us.meta.llama3-3-70b-instruct-v1:0` all returned `ValidationException: Operation not allowed` on `bedrock-runtime:Converse` / `ConverseStream` in `us-east-1` on account `379264687588`.
  - **Blocked:** Full LLM-driven manual investigation (Step 11 LLM loop) and autonomous EventBridge → ECS Agent → Bedrock remediation runs (Steps 12–13) cannot complete until AWS enables Bedrock runtime on account `379264687588`.

### Step 14: Validate Rejected Unsafe Remediations (Live AWS)
- **Verified (`2026-12-19T11:17Z`):**
  - `execute_remediation('scale_service', 'festive-order-worker', '{"delta": 5}')` → `status="blocked"`, `rule="MAX_SCALE_DELTA"` (`Requested scale delta 5 exceeds MAX_SCALE_DELTA=3.`).
  - `execute_remediation('restart_service', 'festive-order-worker', '{}')` → `status="unsupported"`, `rule="LIVE_ACTION_ALLOWLIST"` (`Action 'restart_service' is disabled in live AWS sandbox mode; escalate to human operator.`).
  - `execute_remediation('rollback_config', 'festive-order-worker', '{"target_version": "arn:aws:ecs:us-east-1:379264687588:task-definition/unapproved-hack:99"}')` → `status="blocked"`, `rule="APPROVED_TASK_DEFINITION_ALLOWLIST"`.
  - Zero `ecs:UpdateService` mutations executed.

### Pending Steps
- **Steps 11 (LLM), 12 & 13:** Blocked solely on AWS Support / Customer Verification clearing `ValidationException: Operation not allowed` for `bedrock-runtime:Converse` on account `379264687588`. Once cleared, run `aws_preflight.py --check-bedrock --check-strands`, then execute Scenarios 1 & 2, capture CloudTrail `UpdateService` evidence, and verify live dashboard event timelines.

---

### Release Audit, Vercel Wiring & Unauthenticated Browser Pass (`2026-12-19T11:40Z–12:00Z`)
- **Bedrock Re-Check (`scripts/aws_preflight.py --check-bedrock --check-strands`):** Confirmed `sts` identity (`arn:aws:iam::379264687588:user/Strands_ops`), while `bedrock_converse`, `bedrock_triage_converse`, and `strands_roundtrip` still return `ValidationException: Operation not allowed`.
- **Live Read-Only API Verification (`https://3yye56mpo1.execute-api.us-east-1.amazonaws.com`):**
  - `GET /health` → HTTP `200`, `read_only=true`, `mode="aws-live"`, `agent_heartbeat.status="ONLINE"` (`timestamp="2026-12-19T11:40:23.842869+00:00"`).
  - `GET /dashboard` → HTTP `200`, `data_quality="stale"` (idle >5m, honest `null` 5m metrics), `ecs.running_count=1`, `active_task_definition="festive-order-worker:1"`, `orders={"scope":"run","run_id":"baseline-verify-001","completed":10,"failed":0,"total":10,"completion_rate_pct":100.0}`.
  - `POST /dashboard` → HTTP `404 {"message":"Not Found"}` (API Gateway rejects non-GET methods at the edge).
- **Vercel Production Wiring (`strandsops-2-0`):**
  - Set `NEXT_PUBLIC_API_BASE_URL=https://3yye56mpo1.execute-api.us-east-1.amazonaws.com` and `NEXT_PUBLIC_AWS_REGION=us-east-1` (`Production`).
  - Deployed `vercel deploy --prod --yes --cwd web` → `READY` (`dpl_C4xhrsYQ5MUdz1sruiH515ToP5j3`), aliased to `https://strandsops-2-0.vercel.app`.
- **Unauthenticated Browser Verification (`2026-12-19T11:59Z`, `visited_origins: https://strandsops-2-0.vercel.app`, `blocked_origins: none`):**
  - Loaded `https://strandsops-2-0.vercel.app` anonymously without authentication (`HTTP 200`, title `StrandsOps SRE | Incident Command Center`, `0` console errors).
  - **Live AWS mode (`Live AWS (Read-Only UI)`):** rendered `festive-order-worker` (`1 / 1 tasks`, `Matches Known-Good: YES`, `Rollout: COMPLETED`), `SQS Orders` (`Visible: 0`, `In-Flight: 0`, `DLQ: 0`), `Alarm: OK`, `StrandsOps Agent` (`Heartbeat: ONLINE` with live-updating `Last Beat` timestamps through `11:59:03` UTC), `DynamoDB Orders` (`Completed: 10`, `Pending: 0`, `Failed: 0`, `Order completion rate: 100.0%`), and honest `Data quality: stale` banner + `Unavailable` 5-minute window cards.
  - **Security & read-only controls in browser:** footer rendered `StrandsOps 2.0 · Live AWS (Read-Only API) · Region us-east-1 · Account IAM Role / STS`; neither `379264687588` nor any `AKIA...` key appeared in `body` text or HTML; chaos/remediation mutation controls and the live agent timeline input were disabled (`Live AWS chaos controls disabled on public UI`, `No public mutations`, `Operator-only remediation`).
  - **Simulation toggle:** clicking `Simulation` switched cleanly to `Interactive Simulator` (`0.0%` Peak error rate, `0 ms` P99, `NORMAL`, interactive Chaos lab controls), and toggling back to `Live AWS` restored `1 / 1 tasks` and `Completed: 10`.
- **Benchmarks & Test Suite:**
  - `scripts/run_benchmark.py --live` → `benchmarks/live-aws-benchmark-20261219-114311.json` (`incidents: []`). (Updated `scripts/run_benchmark.py` to call `load_dotenv()` automatically.)
  - `scripts/run_benchmark.py` → `benchmarks/local-policy-matrix-20261219-114136.json` (`mode: "local_policy_matrix"`, static capability table).
  - `.\.venv\Scripts\python.exe -m pytest tests/ -q` → `246 passed` cleanly without manual env overrides (via `tests/conftest.py` test-session isolation from live `.env`).
  - `web` `npx tsc --noEmit` → Exit `0` (`npm run lint` prompts interactively as no `.eslintrc.json` is configured).
  - Produced final [`docs/RELEASE_READINESS_REPORT.md`](RELEASE_READINESS_REPORT.md) and updated `docs/ARCHITECTURE.md`, `README.md`, `DEMO.md`, and `VIDEO.md`.

---

### Medium-Risk Hardening, Live AWS Smoke & Sustained Workload Verification (`2026-12-19T12:20Z–12:48Z`)
- **Failed GitHub Status Check Root Cause & Fix:**
  - `Vercel` commit status failed on `1aa39ab` (`dpl_2b3HH9SEUAGkdatT9PaxW4eVhvEB`) because Vercel's GitHub auto-build cloned repo root `.` instead of `web/` (`Couldn't find any 'pages' or 'app' directory`).
  - Updated Vercel project `strandsops-2-0` (`prj_7Y7X0tN02fsBwnYUq1COKeosuUpy`) `rootDirectory` to `"web"` and added `.github/workflows/ci.yml` (`pytest` + `tsc` + `next build`).
- **Agent Termination / Crash Lock Recovery & Idempotency Fix:**
  - Fixed `IncidentStore` (`IN_PROGRESS` vs `RESOLVED` idempotency states, `allow_in_progress_takeover`, `mark_idempotency_resolved`, `release_incomplete_idempotency`) and `IncidentWorker` (`SIGTERM`/exception redelivery recovery without deleting unfinished SQS messages).
  - Verified with `tests/test_lock_recovery_and_idempotency.py` (`4 passed`, including API `MAX_DDB_SCAN_PAGES=10` and path/body/query bounds).
- **Live AWS End-to-End Smoke Tests (`RUN_LIVE_AWS_TESTS=1`):**
  - `.\.venv\Scripts\python.exe -m pytest tests\test_live_aws_smoke.py -v` → **`6 passed in 98.60s`** (live ECS/heartbeat, 5-order SQS→DDB flow, cold+warm `LiveSafetyPolicy` blocks, isolated DDB idempotency, API method/XSS/limit guards, and 45-request burst shedding returning `200`+`503` and recovering to `200`).
- **Sustained Workload, Repeated Failures & Threshold Calibration (`scripts/validate_workload_and_thresholds.py --yes`):**
  - `sustained-9b55d0b7`: `65/65` (`100%`) unique `COMPLETED` orders in `90.76s`, measured single-worker throughput `0.72 orders/sec` (projected 4-worker ceiling `2.88/s`), `P50=450.25ms`, `P95=450.26ms`, `P99=450.26ms`; verified `3 x 35s = 70.0s` span exceeds `60s` CloudWatch period.
  - `repeat-fail-7fca52f0`: `3` malformed payloads retried twice each (`6` `ValueError` attempts in `/strandops/order-worker`, `OrderProcessingErrors=6.0` in CloudWatch), then purged cleanly.
  - Artifact: `benchmarks/workload-validation-20261219-124530.json`.
