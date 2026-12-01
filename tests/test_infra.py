"""Infrastructure tests: synthesize the stack and check the important wiring."""

import json
from unittest import mock

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from infra.pipeline_definition import build_pipeline_definition
from infra.snapshot_stack import SnapshotPipelineStack


@pytest.fixture(scope="module")
def template() -> Template:
    app = cdk.App()
    stack = SnapshotPipelineStack(
        app,
        "Test",
        env_name="test",
        alert_email="alerts@example.com",
        env=cdk.Environment(account="111111111111", region="us-east-2"),
    )
    return Template.from_stack(stack)


def test_pipeline_has_validate_then_write():
    d = build_pipeline_definition(
        image_uri="img", role_arn="role", default_input_uri="s3://b/k", reports_uri="s3://a/reports", environment={}
    )
    steps = {s["Name"]: s for s in d["Steps"]}
    assert list(steps) == ["ValidateOrders", "WriteSnapshot"]
    assert steps["WriteSnapshot"]["DependsOn"] == ["ValidateOrders"]
    entry = steps["ValidateOrders"]["Arguments"]["AppSpecification"]["ContainerEntrypoint"]
    assert entry == ["python", "-m", "snapshot_job", "validate"]
    # The input file comes from the pipeline parameter the Lambda sets.
    s3_in = steps["WriteSnapshot"]["Arguments"]["ProcessingInputs"][0]["S3Input"]["S3Uri"]
    assert s3_in == {"Get": "Parameters.InputS3Uri"}
    json.dumps(d)  # must be valid JSON


def test_core_resources_exist(template):
    template.resource_count_is("AWS::S3::Bucket", 3)
    template.resource_count_is("AWS::SageMaker::Pipeline", 1)
    template.has_resource_properties("AWS::Glue::Database", {"DatabaseInput": {"Name": "orders_snapshot_test"}})
    template.has_resource_properties("AWS::Athena::WorkGroup", {"Name": "orders-snapshot-test"})
    template.has_resource_properties("AWS::CloudWatch::Dashboard", {"DashboardName": "orders-snapshot-test"})


def test_buckets_are_private_and_encrypted(template):
    for bucket in template.find_resources("AWS::S3::Bucket").values():
        props = bucket["Properties"]
        assert props["PublicAccessBlockConfiguration"]["BlockPublicPolicy"] is True
        assert "BucketEncryption" in props


def test_new_csv_triggers_pipeline(template):
    template.has_resource_properties(
        "AWS::Events::Rule",
        {
            "EventPattern": {
                "source": ["aws.s3"],
                "detail-type": ["Object Created"],
                "detail": Match.object_like({"object": {"key": [{"wildcard": "incoming/*.csv"}]}}),
            }
        },
    )


def test_failures_are_emailed(template):
    template.has_resource_properties(
        "AWS::Events::Rule",
        {
            "EventPattern": Match.object_like(
                {"detail": Match.object_like({"currentPipelineExecutionStatus": ["Failed", "Stopped"]})}
            )
        },
    )
    template.has_resource_properties("AWS::SNS::Subscription", {"Protocol": "email", "Endpoint": "alerts@example.com"})
    template.resource_count_is("AWS::Budgets::Budget", 1)


def test_no_budget_or_email_without_address():
    app = cdk.App()
    stack = SnapshotPipelineStack(
        app, "NoEmail", env_name="x", env=cdk.Environment(account="111111111111", region="us-east-2")
    )
    t = Template.from_stack(stack)
    t.resource_count_is("AWS::Budgets::Budget", 0)
    t.resource_count_is("AWS::SNS::Subscription", 0)


def test_lambda_starts_pipeline_with_file_uri():
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parent.parent / "lambda_fns" / "start_pipeline" / "handler.py"
    with mock.patch("boto3.client") as client, mock.patch.dict("os.environ", {"PIPELINE_NAME": "p"}):
        spec = importlib.util.spec_from_file_location("handler", path)
        handler = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(handler)
        client.return_value.start_pipeline_execution.return_value = {"PipelineExecutionArn": "arn:x"}
        event = {
            "detail": {"bucket": {"name": "land"}, "object": {"key": "incoming/orders_2026-12-01.csv", "etag": "e"}}
        }
        handler.handler(event, None)
        kwargs = client.return_value.start_pipeline_execution.call_args.kwargs
    assert kwargs["PipelineParameters"] == [{"Name": "InputS3Uri", "Value": "s3://land/incoming/orders_2026-12-01.csv"}]
    assert kwargs["PipelineExecutionDisplayName"] == "orders-2026-12-01-csv"
    assert len(kwargs["ClientRequestToken"]) <= 128
