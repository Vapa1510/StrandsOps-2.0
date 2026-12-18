"""AWS CDK v2 application entrypoint for StrandsOps 2.0."""
from __future__ import annotations

import os
import aws_cdk as cdk

from stack import StrandsOpsV2Stack


app = cdk.App()

env = cdk.Environment(
    account=os.getenv("CDK_DEFAULT_ACCOUNT"),
    region=os.getenv("CDK_DEFAULT_REGION", os.getenv("AWS_REGION", "us-east-1")),
)

StrandsOpsV2Stack(
    app,
    "StrandsOpsV2Stack",
    env=env,
    description="StrandsOps 2.0 autonomous festive-commerce reliability sandbox (ECS, SQS, DynamoDB, EventBridge, Bedrock, Read-Only HTTP API)",
)

app.synth()
