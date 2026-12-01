#!/usr/bin/env python3
"""CDK app entry point.

Settings come from CDK context (-c key=value) or environment variables:
  envName      / ENV_NAME       deployment name, default "dev"
  alertEmail   / ALERT_EMAIL    email for failure alerts and the budget (optional)
  budgetUsd    / BUDGET_USD     monthly budget in USD, default 20
  region       / DEPLOY_REGION  AWS Region, default "us-east-2"
"""

import os

import aws_cdk as cdk

from infra.snapshot_stack import SnapshotPipelineStack

app = cdk.App()


def setting(key: str, env_var: str, default=None):
    return app.node.try_get_context(key) or os.environ.get(env_var) or default


env_name = setting("envName", "ENV_NAME", "dev")
SnapshotPipelineStack(
    app,
    f"OrdersSnapshot-{env_name}",
    env_name=env_name,
    alert_email=setting("alertEmail", "ALERT_EMAIL"),
    monthly_budget_usd=float(setting("budgetUsd", "BUDGET_USD", 20)),
    env=cdk.Environment(
        account=os.environ.get("CDK_DEFAULT_ACCOUNT"),
        region=setting("region", "DEPLOY_REGION", "us-east-2"),
    ),
    description="Orders snapshot pipeline: S3 -> SageMaker Pipeline -> Apache Iceberg",
)
cdk.Tags.of(app).add("project", "sagemaker-s3-snapshot-test")
cdk.Tags.of(app).add("env", env_name)

app.synth()
