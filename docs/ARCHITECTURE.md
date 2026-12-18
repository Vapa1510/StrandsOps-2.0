# StrandsOps 2.0 — System Architecture

## 1. End-to-End Flow

```
  Operator Chaos Scripts / Order Generator
        │  (PutItem PENDING + SQS SendMessage)
        ▼
  Amazon SQS: strandops-festive-orders  ──▶  DLQ: strandops-festive-orders-dlq
        │  (long poll, visibility heartbeat)
        ▼
  ECS Fargate: festive-order-worker (no native auto-scaling)
        ├──▶ Amazon DynamoDB: strandops-orders (idempotent conditional COMPLETED)
        └──▶ Amazon CloudWatch: /strandops/order-worker + StrandsOps/FestiveOrders metrics
                │
                ▼ (Backlog >= 30 for 2x60s OR OrderProcessingErrors >= 10 in 1x60s)
  CloudWatch Alarms: strandops-order-backlog & strandops-order-errors
        │
        ▼ (Alarm State Change -> ALARM)
  EventBridge Rule: strandops-backlog-alarm-to-sqs
        │  (resource-policy scoped SendMessage)
        ▼
  Amazon SQS: strandops-incidents
        │
        ▼
  ECS Fargate: strandsops-agent-worker (Strands Agents SDK + Amazon Bedrock)
        ├──▶ Read telemetry, logs (framed untrusted), queue depth, ECS deployment history
        ├──▶ Deterministic LiveSafetyPolicy (allowlist, worker bounds, freshness, locks)
        ├──▶ Bounded ecs:UpdateService (scale_service or rollback_config)
        ├──▶ Business verification (3 soak checks + DynamoDB reconciliation + canary order)
        └──▶ DynamoDB: strandops-incidents (events, safety checks, snapshots, postmortem)
                │
                ▼ (strictly read-only GET)
  API Gateway HTTP API + Python Lambda (infra/api/handler.py)
        │
        ▼ (HTTPS JSON, explicit fresh | stale | unavailable)
  Next.js Dashboard (Live AWS | Simulation)
```

---

## 2. Two Live Chaos Scenarios

1. **Festive Traffic Surge (`scripts/inject_traffic_surge.py`)**
   - Burst arrival rate exceeds single-worker throughput (~2.2 orders/sec).
   - `festive-order-worker` remains on known-good revision (`v1-healthy`) with low error rate.
   - StrandsOps correlates low errors + healthy task definition + growing SQS backlog and scales ECS desired count within `[1, MAX_WORKER_COUNT=4]`.
2. **Faulty Worker Deployment (`scripts/inject_faulty_deployment.py`)**
   - Updates `festive-order-worker` to `festive-order-worker-faulty` (`WORKER_FAULT_MODE=faulty`, `WORKER_REVISION=v2-faulty`).
   - Worker stays running while logging `FestiveCheckoutTaxEngineError`, emitting `OrderProcessingErrors`, and failing orders.
   - StrandsOps inspects logs + `inspect_deployment_history`, identifies the non-known-good faulty revision, and rolls back strictly to `KNOWN_GOOD_TASK_DEFINITION_ARN`.

---

## 3. Preserved Dual Mode

- **Live AWS Mode (`CLOUD_BACKEND=aws`)**: Reads real CloudWatch, SQS, ECS, and DynamoDB state; never fabricates defaults and never falls back to simulation.
- **Simulation Mode (`CLOUD_BACKEND=simulator`)**: Preserves the 4-scenario in-process Python simulator (`CloudInfrastructure`) and interactive browser simulator (`web/lib/engine.ts`) for offline testing and reproducible demos.
