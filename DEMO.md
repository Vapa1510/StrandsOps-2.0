# StrandsOps 2.0 — Demo & Walkthrough Guide

## Two Ways to Demonstrate StrandsOps 2.0

### A. Live AWS Autonomous Sandbox (after operator `cdk deploy`)
1. Open the Next.js dashboard in **Live AWS** mode (`NEXT_PUBLIC_API_BASE_URL` pointing to `StrandsOpsV2Stack.ReadOnlyApiBaseUrl`).
2. Confirm baseline: `festive-order-worker` `1/1`, `strandops-order-backlog` alarm `OK`, read-only notice active (zero public mutation buttons).
3. **Scenario 1 — Festive Traffic Surge:**
   ```bash
   python scripts/inject_traffic_surge.py --yes
   ```
   - Watch SQS backlog climb -> CloudWatch alarm enters `ALARM` -> EventBridge pushes to `strandops-incidents` -> ECS Agent inspects telemetry, logs, queue, and deployment history -> scales worker within `[1, 4]` -> verifies 3 soak checkpoints + canary order -> writes postmortem to DynamoDB.
4. **Scenario 2 — Faulty Deployment Rollback:**
   ```bash
   python scripts/reset_demo.py --yes --wait-ok
   python scripts/inject_faulty_deployment.py --yes
   ```
   - Worker logs `FestiveCheckoutTaxEngineError` while running -> EventBridge triggers ECS Agent -> agent correlates error logs with non-known-good task definition -> rolls back strictly to `KNOWN_GOOD_TASK_DEFINITION_ARN` -> canary order succeeds -> postmortem persisted.
5. **Reset Sandbox:**
   ```bash
   python scripts/reset_demo.py --yes --wait-ok
   ```

### B. Interactive Simulation Mode (Zero AWS Account Required)
1. Toggle the Header switch to **Simulation** (or run locally with `CLOUD_BACKEND=simulator`).
2. Stage any of the 4 simulated outages in `Chaos lab`, click **Run triage**, inspect the 5-step trace, and open the generated Markdown postmortem.
3. Local Strands + Bedrock CLI/Streamlit paths remain intact:
   ```bash
   streamlit run src/strandops/web.py
   python -m strandops.cli
   ```
