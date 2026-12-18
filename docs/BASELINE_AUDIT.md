# Baseline Audit — StrandsOps Repository (Pre-Upgrade)

**Date:** 2026-12-18  
**Branch / Tag:** `main` at `87b1d9c` (tagged as `pre-festive-upgrade`)  
**Audited Path:** `c:\Users\Vansh\Desktop\strandops\strandops-sre`

---

## 1. Executive Summary

StrandsOps v1 provides a solid Strands Agents SDK + Bedrock SRE agent loop, a 4-scenario in-process Python simulator (`CloudInfrastructure`), a pluggable `ActionRegistry` with 8 typed remediation plugins, a semantic incident playbook cache, and a Next.js incident dashboard (`web/`). However, it currently operates as two decoupled local/in-browser simulators rather than an AWS-native autonomous reliability system.

---

## 2. Working & Reusable Components

| Component | Path | Status & Notes |
|---|---|---|
| Cloud Provider ABC | `src/strandops/simulator/provider.py` | Clean `CloudProvider` contract + `get_cloud_provider()` singleton factory |
| Simulator Backend | `src/strandops/simulator/cloud.py` | Working 4-scenario chaos engine (`SQS_POISON_PILL`, `MEMORY_LEAK_OOM`, `RATE_LIMIT_MISCONFIG`, `DB_CONNECTION_STARVATION`) |
| Domain Models | `src/strandops/simulator/models.py` | Pydantic models for telemetry, queue state, logs, and incidents |
| SLA Config | `src/strandops/sla.py` | Env-backed SLA helpers (`SLA_MAX_P99_LATENCY_MS`, `SLA_MAX_ERROR_RATE_PERCENT`) |
| Playbook Cache | `src/strandops/cache.py` | Deterministic SHA-256 signature cache (`IncidentCache`) |
| Plugin Registry | `src/strandops/plugins/registry.py`, `actions.py`, `base.py` | Typed remediation plugins (`QuarantineMessages`, `RestartService`, `RollbackConfig`, `ScaleService`, etc.) |
| Strands Tools | `src/strandops/tools/*.py` | `inspect_telemetry`, `fetch_error_logs`, `inspect_queue_health`, `analyze_blast_radius`, `execute_remediation`, `verify_system_recovery`, `generate_incident_postmortem` |
| Agent & CLI / Streamlit | `src/strandops/agent.py`, `cli.py`, `web.py` | Working local Strands + Bedrock/OpenAI/Ollama entrypoints |
| Next.js Dashboard | `web/app/`, `web/components/`, `web/lib/engine.ts` | Styled UI with topology map, chaos lab, agent console, telemetry table, action drawer, postmortem modal |

---

## 3. Critical Gaps & False-Success Paths Found

### 3.1 `src/strandops/simulator/aws_provider.py` (`LiveAWSProvider`)
1. **Fabricated telemetry on failure / missing metrics**: `get_telemetry()` catches all exceptions and returns hardcoded `p99_latency_ms=48.0`, `error_rate_pct=0.0`, `p50=18.0`, `p95=38.0`, `requests_per_sec=145.0`, `memory_usage_mb=220.0`, `cpu_usage_pct=14.5`, marking services `HEALTHY`.
2. **Hardcoded / mismatched resource targets**: Queries `AWS/ApplicationELB` `TargetGroup=tg-{svc}` for hardcoded services (`api-gateway`, `order-service`, `payment-gateway`, `inventory-worker`) instead of real ECS/SQS/CloudWatch metrics.
3. **Silent failures in logs & queue state**: `get_logs()` swallows exceptions and returns `[]`; `get_queue_state()` hardcodes `approximate_messages_not_visible=0` and swallows SQS errors.
4. **Stubbed remediation methods returning `"status": "success"`**:
   - `rollback_service_config()` does not call ECS and unconditionally returns `"status": "success"`.
   - `drain_service_traffic()`, `flush_cache()`, `trip_circuit_breaker()`, `reroute_traffic()` are pure stubs returning `"status": "success"`.
   - `restart_service_instance()` and `scale_service_instances()` swallow exceptions and still return `"status": "success"`.
   - `quarantine_queue_messages()` simulates dry-run `"status": "success"` when queue URLs are unconfigured.

### 3.2 `src/strandops/agent.py` & Tooling
1. **Hardcoded demo account ID**: `get_provider_info()` falls back to `AWS_ACCOUNT_ID = "379264687588"`.
2. **Incomplete credential check**: `has_keys = bool(os.getenv("AWS_ACCESS_KEY_ID") and os.getenv("AWS_SECRET_ACCESS_KEY"))` misses IAM task roles, AWS SSO profiles, and STS temporary credentials via `boto3.Session()`.
3. **Missing live AWS diagnostic/verification capabilities**:
   - No `inspect_deployment_history` tool for ECS task definitions, rollouts, or stopped task reasons.
   - No deterministic non-LLM safety policy gate enforcing allowlists, max worker caps, fresh evidence checks, or deployment-in-progress locks.
   - No untrusted log framing (`[UNTRUSTED_LOG_DATA]`) against prompt injection in CloudWatch logs.
   - `verify_system_recovery` only inspects service metrics/queue poison pills — no ECS rollout stability, SQS drain trend, DynamoDB order reconciliation, or live canary order verification.
4. **Baseline test issue**: `test_provider_info_reports_two_tier_configuration` failed when `.env` overrode `BEDROCK_TRIAGE_MODEL_ID` with a Sonnet model ID instead of Haiku, and unmocked `LiveAWSProvider` tests attempted live network calls when `.env` keys were loaded.

### 3.3 `web/` Frontend & Backend Disconnect
1. `web/app/api/*` routes exclusively read/write the in-memory TypeScript simulator (`web/lib/engine.ts`).
2. No Live AWS vs Simulation mode toggle, no real AWS read-only backend client (`GET /dashboard`, `GET /incidents`, `GET /incidents/{id}/postmortem`), no festive commerce business-impact panel, and `Header.tsx` hardcodes `"Claude 3.5 Sonnet"`.
3. `web/lib/config.ts` was untracked on `main` and contained `"379264687588"` fallback.

### 3.4 Environment Observations
- `.venv` Python 3.14.3 had its editable package pointing to an older path (`C:\Users\Vansh\Desktop\amazon_veristead-mcp\strandops-sre`) before re-installation.
- `git`, `node`, `npm`, `docker`, and `aws` CLI are installed; `aws-cdk` (`cdk`) was not installed globally at audit time.

---

## 4. Upgrade Strategy

Preserve the working simulator mode intact (`CLOUD_BACKEND=simulator`) and upgrade `LiveAWSProvider`, tools, safety policy, ECS runtime, CDK infrastructure, read-only API, and Next.js dashboard on branch `hackathon/strandops-v2` without fabricating AWS telemetry or silently falling back to simulation.
