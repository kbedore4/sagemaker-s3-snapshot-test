"""SageMaker Pipeline definition (the JSON SageMaker runs), built as a plain dict.

Two Processing steps, run in order:
  1. ValidateOrders  - checks the CSV; fails the run (and alerts) if the data is bad.
  2. WriteSnapshot   - loads the CSV into the Iceberg table as one new snapshot.

Writing the JSON directly keeps deploys free of the SageMaker SDK.
Reference: https://docs.aws.amazon.com/sagemaker/latest/dg/pipeline-definition-schema.html
"""

INPUT_PARAM = "InputS3Uri"
INPUT_DIR = "/opt/ml/processing/input/data"
REPORT_DIR = "/opt/ml/processing/output/report"


def _processing_step(
    name: str,
    command: str,
    *,
    image_uri: str,
    role_arn: str,
    instance_type: str,
    environment: dict,
    outputs: list | None = None,
    extra_args: list | None = None,
    depends_on: list | None = None,
) -> dict:
    source = {"Get": f"Parameters.{INPUT_PARAM}"}
    args = {
        "ProcessingResources": {
            "ClusterConfig": {"InstanceCount": 1, "InstanceType": instance_type, "VolumeSizeInGB": 20}
        },
        "AppSpecification": {
            "ImageUri": image_uri,
            "ContainerEntrypoint": ["python", "-m", "snapshot_job", command],
            "ContainerArguments": ["--input-dir", INPUT_DIR, "--source-uri", source] + (extra_args or []),
        },
        "RoleArn": role_arn,
        "ProcessingInputs": [
            {
                "InputName": "orders",
                "AppManaged": False,
                "S3Input": {
                    "S3Uri": source,
                    "LocalPath": INPUT_DIR,
                    "S3DataType": "S3Prefix",
                    "S3InputMode": "File",
                    "S3DataDistributionType": "FullyReplicated",
                },
            }
        ],
        "StoppingCondition": {"MaxRuntimeInSeconds": 1800},
        "Environment": environment,
    }
    if outputs:
        args["ProcessingOutputConfig"] = {"Outputs": outputs}
    step = {"Name": name, "Type": "Processing", "Arguments": args}
    if depends_on:
        step["DependsOn"] = depends_on
    return step


def build_pipeline_definition(
    *,
    image_uri: str,
    role_arn: str,
    default_input_uri: str,
    reports_uri: str,
    environment: dict,
    instance_type: str = "ml.t3.medium",
) -> dict:
    common = {"image_uri": image_uri, "role_arn": role_arn, "instance_type": instance_type, "environment": environment}
    report_output = {
        "OutputName": "validation-report",
        "AppManaged": False,
        "S3Output": {
            "S3Uri": {"Std:Join": {"On": "/", "Values": [reports_uri, {"Get": "Execution.PipelineExecutionId"}]}},
            "LocalPath": REPORT_DIR,
            "S3UploadMode": "EndOfJob",
        },
    }
    return {
        "Version": "2020-12-01",
        "Metadata": {},
        "Parameters": [{"Name": INPUT_PARAM, "Type": "String", "DefaultValue": default_input_uri}],
        "Steps": [
            _processing_step(
                "ValidateOrders",
                "validate",
                outputs=[report_output],
                extra_args=["--report-dir", REPORT_DIR],
                **common,
            ),
            _processing_step("WriteSnapshot", "write", depends_on=["ValidateOrders"], **common),
        ],
    }
