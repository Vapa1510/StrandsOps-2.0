# Festive Order Workload (`workload/`)

Real AWS-hosted festive commerce order-processing workload for **StrandsOps 2.0**.

## Files
- `worker.py` — ECS Fargate worker long-polling SQS (`strandops-festive-orders`), performing idempotent conditional DynamoDB writes (`strandops-orders`), extending visibility timeouts, deleting messages only after persistence, and emitting structured JSON logs + CloudWatch metrics (`OrdersProcessed`, `OrderProcessingErrors`, `ProcessingLatencyMs`).
- `order_generator.py` — Synthetic festive order generator (`GIFT-XXXX`, `run_id`, INR amounts) writing `PENDING` records to DynamoDB and enqueuing to SQS, plus `--canary` end-to-end verification.
- `Dockerfile` — Minimal non-root Python 3.12 container image for the worker.

## Controlled Fault Modes
- `WORKER_FAULT_MODE=healthy` (default): processes orders with `WORKER_PROCESS_DELAY_MS` (default `450` ms) and marks DynamoDB `COMPLETED`.
- `WORKER_FAULT_MODE=faulty`: simulates a bad deployment (`FestiveCheckoutTaxEngineError`) that stays running while logging structured `ERROR` entries, emitting `OrderProcessingErrors`, and failing orders so SQS backlog climbs and triggers the CloudWatch alarm.
