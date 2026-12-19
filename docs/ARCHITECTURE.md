# StrandsOps 2.0 — System Architecture

## 1. Deployed AWS & Frontend Architecture (`StrandsOpsV2Stack`, `us-east-1`)

The diagram below reflects the actual deployed `StrandsOpsV2Stack` resources in `infra/stack.py`, IAM role boundaries, and the Vercel read-only public frontend (`https://strandsops-2-0.vercel.app`).

```mermaid
flowchart TB
    subgraph Operator["Operator CLI (Local / IAM User)"]
        CLI["scripts/inject_traffic_surge.py\nscripts/inject_faulty_deployment.py\nscripts/reset_demo.py"]
    end

    subgraph VPC["AWS VPC: StrandsOpsVpc (2 AZ Public Subnets, 0 NAT Gateways)"]
        subgraph WorkerECS["ECS Fargate Service: festive-order-worker (desired=1, no native auto-scaling)"]
            Worker["OrderWorkerContainer\nfestive-order-worker:1 (v1-healthy)\nor festive-order-worker-faulty:1 (v2-faulty)\nSG: FargateTaskSecurityGroup (no inbound)"]
        end

        subgraph AgentECS["ECS Fargate Service: strandsops-agent-worker (desired=1)"]
            Agent["StrandsOpsAgentContainer\nStrands Agents SDK + incident_worker.py\nDeterministic LiveSafetyPolicy\nSG: FargateTaskSecurityGroup (no inbound)"]
        end
    end

    subgraph Messaging["Amazon SQS + DLQs"]
        OrdersQ["SQS: strandops-festive-orders\n(60s visibility, 20s long-poll)"]
        OrdersDLQ["SQS DLQ: strandops-festive-orders-dlq\n(maxReceiveCount=10, 14d retention)"]
        IncidentsQ["SQS: strandops-incidents\n(300s visibility, EventBridge SourceArn policy)"]
        IncidentsDLQ["SQS DLQ: strandops-incidents-dlq\n(maxReceiveCount=3, 14d retention)"]
    end

    subgraph Data["Amazon DynamoDB (PAY_PER_REQUEST)"]
        OrdersDB[("DynamoDB: strandops-orders\nPK: order_id\nGSIs: run_id-index, status-index")]
        IncidentsDB[("DynamoDB: strandops-incidents\nPK: incident_id, SK: item_type\nMETADATA, EVENT#*, SYSTEM#HEARTBEAT,\nLOCK#ACTIVE_INCIDENT, IDEMPOTENCY#*")]
    end

    subgraph Observability["CloudWatch & EventBridge"]
        WorkerLogs["CloudWatch Logs\n/strandops/order-worker"]
        AgentLogs["CloudWatch Logs\n/strandops/agent-worker"]
        CWMetrics["CloudWatch Metrics\nNamespace: StrandsOps/FestiveOrders"]
        Alarms["CloudWatch Alarms\n1) strandops-order-backlog (>=30, 2x60s)\n2) strandops-order-errors (>=10, 1x60s)"]
        EB["EventBridge Rule\nstrandops-backlog-alarm-to-sqs\n(Alarm State Change -> ALARM)"]
    end

    subgraph AI["Amazon Bedrock (us-east-1)"]
        Bedrock["bedrock-runtime:Converse / ConverseStream\nus.anthropic.claude-sonnet-4-6\nus.anthropic.claude-haiku-4-5-20251001-v1:0"]
    end

    subgraph PublicAPI["Strictly Read-Only Public Ingress"]
        APIGW["API Gateway HTTP API\n3yye56mpo1.execute-api.us-east-1.amazonaws.com\nRoutes: GET /health, /dashboard, /incidents,\n/incidents/{id}, /incidents/{id}/postmortem\nThrottle: 10 RPS / burst 20"]
        Lambda["AWS Lambda: strandops-readonly-api\nPython 3.12 (infra/api/handler.py)\nReadOnlyApiLambdaRole (zero mutations)"]
        Vercel["Vercel Production Frontend\nhttps://strandsops-2-0.vercel.app\nDual-Mode: Live AWS | Browser Simulation"]
    end

    CLI -->|"SendMessage"| OrdersQ
    CLI -->|"PutItem PENDING"| OrdersDB
    CLI -.->|"Operator Chaos / Reset\necs:UpdateService"| Worker

    OrdersQ -->|"Consume + Heartbeat"| Worker
    OrdersQ -.->|"Redrive after 10 receives"| OrdersDLQ
    Worker -->|"Conditional Put/Update\n(COMPLETED / FAILED)"| OrdersDB
    Worker -->|"Structured JSON + EMF"| WorkerLogs
    Worker -->|"PutMetricData"| CWMetrics

    CWMetrics --> Alarms
    OrdersQ --> Alarms
    Alarms -->|"ALARM"| EB
    EB -->|"Scoped sqs:SendMessage"| IncidentsQ
    IncidentsQ -.->|"Redrive after 3 receives"| IncidentsDLQ

    IncidentsQ -->|"Poll + Visibility Extend"| Agent
    Agent -->|"Logs"| AgentLogs
    Agent -->|"Read Metrics / Alarms"| CWMetrics
    Agent -->|"Read Queue Depth"| OrdersQ
    Agent -->|"DLQ Redrive\n(StartMessageMoveTask)"| OrdersDLQ
    Agent -->|"Read Logs\n[UNTRUSTED_LOG_DATA]"| WorkerLogs
    Agent <-->|"Converse / ConverseStream\n(Blocked at account level today)"| Bedrock
    Agent -->|"Describe & Policy-gated ecs:UpdateService\n(scale [1..4] or rollback_config)"| Worker
    Agent -->|"Send Canary Order"| OrdersQ
    Agent -->|"Reconcile Orders"| OrdersDB
    Agent -->|"Heartbeat, Locks, Events,\nSafety Checks, Postmortem"| IncidentsDB

    Vercel -->|"HTTPS GET (CORS, no-store)"| APIGW
    APIGW --> Lambda
    Lambda -->|"Read-only DescribeServices /\nDescribeTaskDefinition"| Worker
    Lambda -->|"Read-only GetQueueAttributes"| OrdersQ
    Lambda -->|"Read-only GetQueueAttributes"| OrdersDLQ
    Lambda -->|"Read-only GetMetricData /\nDescribeAlarms"| CWMetrics
    Lambda -->|"Read-only Query / Scan"| OrdersDB
    Lambda -->|"Read-only GetItem / Query / Scan"| IncidentsDB
```

---

## 2. Two Canonical Live Failure Scenarios

1. **Festive Traffic Surge (`scripts/inject_traffic_surge.py`)**
   - Burst arrival rate (`4.0 orders/sec`, `420` orders) exceeds single-worker throughput (`~2.2 orders/sec` at `450ms` processing delay).
   - `festive-order-worker` remains on known-good revision (`festive-order-worker:1`, `v1-healthy`) with low error rate.
   - StrandsOps correlates low errors + healthy task definition + growing SQS backlog and scales ECS desired count within `[1, MAX_WORKER_COUNT=4]`.
2. **Faulty Worker Deployment (`scripts/inject_faulty_deployment.py`)**
   - Updates `festive-order-worker` to `festive-order-worker-faulty:1` (`WORKER_FAULT_MODE=faulty`, `WORKER_REVISION=v2-faulty`).
   - Worker stays running while logging `FestiveCheckoutTaxEngineError`, emitting `OrderProcessingErrors`, and failing orders.
   - StrandsOps inspects logs + `inspect_deployment_history`, identifies the non-known-good faulty revision, and rolls back strictly to `KNOWN_GOOD_TASK_DEFINITION_ARN` (`festive-order-worker:1`).

---

## 3. Preserved Dual Mode & Honest Telemetry Contract

- **Live AWS Mode (`CLOUD_BACKEND=aws` / `NEXT_PUBLIC_API_BASE_URL` set):** Reads real CloudWatch, SQS, ECS, and DynamoDB state; emits `data_quality: "fresh" | "stale" | "unavailable"` and `null` on missing metrics; never fabricates defaults and never falls back to simulation.
- **Simulation Mode (`CLOUD_BACKEND=simulator` / UI `Simulation` toggle):** Preserves the 4-scenario in-process Python simulator (`CloudInfrastructure`) and interactive browser simulator (`web/lib/engine.ts`) for offline testing and reproducible demos.
