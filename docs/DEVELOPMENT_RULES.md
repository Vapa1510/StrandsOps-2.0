# StrandsOps 2.0 — Development Rules & Non-Negotiable Constraints

These rules govern all code, infrastructure, API handlers, scripts, and documentation in `strandops-sre`.

1. **Preserve Simulator Mode**
   - `CLOUD_BACKEND=simulator` (`CloudInfrastructure` in `src/strandops/simulator/cloud.py`) and the interactive in-browser Simulation mode in `web/` must remain intact and passing all regression tests.

2. **Never Fabricate AWS Telemetry or Success Responses**
   - `LiveAWSProvider` and `infra/api/handler.py` must never invent default latencies, error rates, queue depths, or `"status": "success"` responses when AWS calls fail or metrics are absent.
   - Missing or failed telemetry must be returned explicitly as `null` / `unavailable` / `stale` with a diagnostic reason.

3. **Never Silently Fall Back to Simulation**
   - When `CLOUD_BACKEND=aws` (or the dashboard is in **Live AWS** mode), errors or missing backends must surface as explicit unavailable/error states — never silently fall back to `CloudInfrastructure` or `web/lib/engine.ts`.

4. **Standard AWS Credential Resolution (IAM Roles First)**
   - Never hardcode AWS access keys, secret keys, or fallback account IDs (`379264687588`) inside runtime code.
   - Use standard `boto3.Session()` resolution (ECS Task IAM Role -> Lambda Execution Role -> AWS SSO / profile -> environment variables) and resolve account IDs dynamically via STS when needed.

5. **Allowlisted Sandbox Resources & Deterministic Safety Policy**
   - All live AWS mutations must pass deterministic Python validation (`src/strandops/safety_policy.py`) outside the LLM:
     - Only allowlisted ECS cluster/services (`STRANDSOPS_ALLOWED_CLUSTER`, `STRANDSOPS_ALLOWED_SERVICE`).
     - Worker desired count strictly bounded (`[1, MAX_WORKER_COUNT]`, default max `4`), bounded scale delta.
     - Rollbacks strictly restricted to allowlisted known-good task definition ARNs (`KNOWN_GOOD_TASK_DEFINITION_ARN` / `APPROVED_TASK_DEFINITION_ARNS`).
     - Fresh diagnostic evidence required before mutating.
     - Overlapping mutations blocked while an ECS deployment is `IN_PROGRESS` or an incident lock is active.
     - Unsupported live actions explicitly rejected and escalated.

6. **Verify Actual Recovery Before Reporting Success**
   - Live recovery (`verify_system_recovery`) must verify ECS service stability (`runningCount == desiredCount`, active primary deployment `COMPLETED`, intended task definition), SQS backlog draining, acceptable error rate, DynamoDB order reconciliation, and a live synthetic canary order check.
   - DLQ messages must never be reported as recovered customer orders.

7. **Treat CloudWatch Logs as Untrusted Data**
   - Log messages from workers or external requests must be framed/sanitized (`[UNTRUSTED_LOG_DATA]...[/UNTRUSTED_LOG_DATA]`, truncated, stripped of control chars) so injected text in order payloads or logs cannot hijack tool execution.

8. **No Public Mutation Endpoints**
   - The public API Gateway + Lambda backend is **strictly read-only** (`GET` routes only).
   - No Bedrock calls, chaos injection, or ECS mutations may be exposed over unauthenticated public HTTP endpoints.

9. **Live Deployment & Spend Gate**
   - Never run `cdk deploy`, delete AWS resources, or alter IAM permissions without explicit operator approval.
   - Limit live chaos scope to exactly two scenarios: **traffic surge** and **faulty deployment**.
