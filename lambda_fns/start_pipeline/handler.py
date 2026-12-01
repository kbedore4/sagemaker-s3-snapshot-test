"""Starts the SageMaker Pipeline when a CSV lands in the landing bucket (via EventBridge)."""

import hashlib
import os
import re

import boto3

sagemaker = boto3.client("sagemaker")


def handler(event, _context):
    bucket = event["detail"]["bucket"]["name"]
    key = event["detail"]["object"]["key"]
    etag = event["detail"]["object"].get("etag", "")
    uri = f"s3://{bucket}/{key}"

    # Same object + same content => same token, so a duplicate event never starts a second run.
    token = hashlib.sha256(f"{uri}:{etag}".encode()).hexdigest()[:64]
    display = re.sub(r"[^a-zA-Z0-9-]", "-", key.rsplit("/", 1)[-1])[:82].strip("-") or "load"

    resp = sagemaker.start_pipeline_execution(
        PipelineName=os.environ["PIPELINE_NAME"],
        PipelineExecutionDisplayName=display,
        PipelineParameters=[{"Name": "InputS3Uri", "Value": uri}],
        ClientRequestToken=token,
    )
    print(f"Started {resp['PipelineExecutionArn']} for {uri}")
    return {"executionArn": resp["PipelineExecutionArn"], "input": uri}
