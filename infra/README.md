# StrandsOps 2.0 Infrastructure (`infra/`)

AWS CDK v2 Python stack for the StrandsOps 2.0 festive commerce sandbox.

## Local Synthesis (Zero AWS Mutations)
```bash
cd infra
pip install -r requirements.txt
cdk synth
```

## Deployment Gate
Never run `cdk deploy` without explicit operator confirmation after inspecting `cdk diff`.
