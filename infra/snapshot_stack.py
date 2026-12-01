"""Everything the snapshot pipeline needs in AWS, in one CDK stack.

S3 landing ─► EventBridge ─► Lambda ─► SageMaker Pipeline ─► Iceberg table (S3 + Glue) ─► Athena
                                               │
                               failures ─► SNS email   CloudWatch dashboard   Budget alert
"""

from pathlib import Path

from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
)
from aws_cdk import aws_athena as athena
from aws_cdk import aws_budgets as budgets
from aws_cdk import aws_cloudwatch as cw
from aws_cdk import aws_cloudwatch_actions as cw_actions
from aws_cdk import aws_ecr_assets as ecr_assets
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_glue as glue
from aws_cdk import aws_iam as iam
from aws_cdk import aws_lambda as lambda_
from aws_cdk import aws_logs as logs
from aws_cdk import aws_s3 as s3
from aws_cdk import aws_s3_deployment as s3deploy
from aws_cdk import aws_sagemaker as sagemaker
from aws_cdk import aws_sns as sns
from aws_cdk import aws_sns_subscriptions as subs
from constructs import Construct

from .pipeline_definition import build_pipeline_definition

ROOT = Path(__file__).resolve().parent.parent
METRICS_NAMESPACE = "OrdersSnapshot"
PIPELINE_METRICS_NAMESPACE = "AWS/Sagemaker/ModelBuildingPipeline"
INCOMING_PREFIX = "incoming/"


class SnapshotPipelineStack(Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        env_name: str,
        alert_email: str | None = None,
        monthly_budget_usd: float = 20,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        pipeline_name = f"orders-snapshot-{env_name}"  # lowercase: SageMaker lowercases pipeline ARNs
        glue_db_name = f"orders_snapshot_{env_name}"
        table_name = "orders"

        # ---------- Storage ----------
        # Sandbox settings: buckets are emptied and deleted with the stack.
        bucket_defaults = dict(
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )
        landing = s3.Bucket(self, "LandingBucket", event_bridge_enabled=True, **bucket_defaults)
        lake = s3.Bucket(self, "LakeBucket", **bucket_defaults)
        artifacts = s3.Bucket(
            self,
            "ArtifactsBucket",
            lifecycle_rules=[s3.LifecycleRule(prefix="athena-results/", expiration=Duration.days(30))],
            **bucket_defaults,
        )

        # Sample files go to samples/ (which does NOT trigger the pipeline). Copy one into incoming/ to run it.
        s3deploy.BucketDeployment(
            self,
            "SampleData",
            sources=[s3deploy.Source.asset(str(ROOT / "sample_data"))],
            destination_bucket=landing,
            destination_key_prefix="samples/",
            prune=True,
        )

        glue_db = glue.CfnDatabase(
            self,
            "GlueDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name=glue_db_name,
                description="Orders snapshots (Apache Iceberg tables)",
                location_uri=lake.s3_url_for_object("warehouse/"),
            ),
        )

        # ---------- Processing image (built from ./job and pushed to ECR by `cdk deploy`) ----------
        image = ecr_assets.DockerImageAsset(
            self, "JobImage", directory=str(ROOT / "job"), platform=ecr_assets.Platform.LINUX_AMD64
        )

        # ---------- Role used by the pipeline and its processing jobs ----------
        role = iam.Role(
            self,
            "SageMakerRole",
            assumed_by=iam.ServicePrincipal("sagemaker.amazonaws.com"),
            description="Runs the orders snapshot pipeline and its processing jobs",
        )
        landing.grant_read(role)
        lake.grant_read_write(role)
        artifacts.grant_write(role, "reports/*")
        image.repository.grant_pull(role)
        role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "glue:GetDatabase",
                    "glue:GetTable",
                    "glue:GetTables",
                    "glue:CreateTable",
                    "glue:UpdateTable",
                ],
                resources=[
                    self.format_arn(service="glue", resource="catalog"),
                    self.format_arn(service="glue", resource="database", resource_name=glue_db_name),
                    self.format_arn(service="glue", resource="table", resource_name=f"{glue_db_name}/*"),
                ],
            )
        )
        role.add_to_policy(
            iam.PolicyStatement(
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],
                conditions={"StringEquals": {"cloudwatch:namespace": METRICS_NAMESPACE}},
            )
        )
        role.add_to_policy(
            iam.PolicyStatement(
                actions=["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents", "logs:DescribeLogStreams"],
                resources=[
                    self.format_arn(
                        service="logs",
                        resource="log-group",
                        resource_name="/aws/sagemaker/*",
                        arn_format=self._colon_arn(),
                    )
                ],
            )
        )
        role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "sagemaker:CreateProcessingJob",
                    "sagemaker:DescribeProcessingJob",
                    "sagemaker:StopProcessingJob",
                    "sagemaker:AddTags",
                    "sagemaker:ListTags",
                ],
                resources=[self.format_arn(service="sagemaker", resource="processing-job", resource_name="*")],
            )
        )
        role.add_to_policy(
            iam.PolicyStatement(
                actions=["iam:PassRole"],
                resources=[role.role_arn],
                conditions={"StringEquals": {"iam:PassedToService": "sagemaker.amazonaws.com"}},
            )
        )

        # ---------- SageMaker Pipeline ----------
        definition = build_pipeline_definition(
            image_uri=image.image_uri,
            role_arn=role.role_arn,
            default_input_uri=landing.s3_url_for_object(f"{INCOMING_PREFIX}orders_2026-12-01.csv"),
            reports_uri=artifacts.s3_url_for_object("reports"),
            environment={
                "GLUE_DATABASE": glue_db_name,
                "TABLE_NAME": table_name,
                "WAREHOUSE_URI": lake.s3_url_for_object("warehouse"),
                "AWS_REGION": self.region,
                "METRICS_NAMESPACE": METRICS_NAMESPACE,
                "PIPELINE_NAME": pipeline_name,
            },
        )
        pipeline = sagemaker.CfnPipeline(
            self,
            "Pipeline",
            pipeline_name=pipeline_name,
            pipeline_display_name=pipeline_name,
            pipeline_description="Validates an orders CSV and writes it to Iceberg as a new snapshot",
            role_arn=role.role_arn,
            pipeline_definition={"PipelineDefinitionBody": self.to_json_string(definition)},
        )
        pipeline.node.add_dependency(role)
        pipeline.node.add_dependency(glue_db)
        pipeline_arn = self.format_arn(service="sagemaker", resource="pipeline", resource_name=pipeline_name)

        # ---------- Trigger: new CSV in landing/incoming/ starts a run ----------
        starter = lambda_.Function(
            self,
            "StartPipelineFn",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset(str(ROOT / "lambda_fns" / "start_pipeline")),
            timeout=Duration.seconds(30),
            environment={"PIPELINE_NAME": pipeline_name},
            log_group=logs.LogGroup(
                self, "StartPipelineLogs", retention=logs.RetentionDays.ONE_MONTH, removal_policy=RemovalPolicy.DESTROY
            ),
        )
        starter.add_to_role_policy(
            iam.PolicyStatement(actions=["sagemaker:StartPipelineExecution"], resources=[pipeline_arn])
        )
        events.Rule(
            self,
            "NewFileRule",
            description="Start the snapshot pipeline when a CSV lands in incoming/",
            event_pattern=events.EventPattern(
                source=["aws.s3"],
                detail_type=["Object Created"],
                detail={
                    "bucket": {"name": [landing.bucket_name]},
                    "object": {"key": [{"wildcard": f"{INCOMING_PREFIX}*.csv"}]},
                },
            ),
            targets=[targets.LambdaFunction(starter, retry_attempts=2)],
        )

        # ---------- Monitoring ----------
        alerts = sns.Topic(self, "AlertsTopic", display_name="Orders snapshot pipeline alerts")
        if alert_email:
            alerts.add_subscription(subs.EmailSubscription(alert_email))

        events.Rule(
            self,
            "PipelineFailedRule",
            description="Email when a pipeline run fails or is stopped",
            event_pattern=events.EventPattern(
                source=["aws.sagemaker"],
                detail_type=["SageMaker Model Building Pipeline Execution Status Change"],
                detail={"currentPipelineExecutionStatus": ["Failed", "Stopped"], "pipelineArn": [pipeline_arn]},
            ),
            targets=[
                targets.SnsTopic(
                    alerts,
                    message=events.RuleTargetInput.from_text(
                        f"Orders snapshot run {events.EventField.from_path('$.detail.pipelineExecutionDisplayName')} "
                        f"ended with status {events.EventField.from_path('$.detail.currentPipelineExecutionStatus')}. "
                        f"Details: https://{self.region}.console.aws.amazon.com/sagemaker/home?region={self.region}"
                        f" (Pipelines > {pipeline_name}). Execution: "
                        f"{events.EventField.from_path('$.detail.pipelineExecutionArn')}"
                    ),
                )
            ],
        )

        def pipeline_metric(name: str, stat: str = "Sum") -> cw.Metric:
            return cw.Metric(
                namespace=PIPELINE_METRICS_NAMESPACE,
                metric_name=name,
                dimensions_map={"PipelineName": pipeline_name},
                statistic=stat,
                period=Duration.hours(1),
            )

        def job_metric(name: str) -> cw.Metric:
            return cw.Metric(
                namespace=METRICS_NAMESPACE,
                metric_name=name,
                dimensions_map={"PipelineName": pipeline_name},
                statistic="Sum",
                period=Duration.hours(1),
            )

        starter_errors = cw.Alarm(
            self,
            "TriggerErrorsAlarm",
            alarm_description="The Lambda that starts the pipeline is failing",
            metric=starter.metric_errors(period=Duration.minutes(5)),
            threshold=1,
            evaluation_periods=1,
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        starter_errors.add_alarm_action(cw_actions.SnsAction(alerts))

        dashboard = cw.Dashboard(self, "Dashboard", dashboard_name=f"orders-snapshot-{env_name}")
        dashboard.add_widgets(
            cw.TextWidget(
                markdown=(
                    f"# Orders snapshot pipeline ({env_name})\n"
                    f"Drop a CSV into `s3://{landing.bucket_name}/{INCOMING_PREFIX}` to create a snapshot. "
                    f"Query table `{glue_db_name}.{table_name}` in Athena (workgroup `orders-snapshot-{env_name}`)."
                ),
                width=24,
                height=2,
            )
        )
        dashboard.add_widgets(
            cw.GraphWidget(
                title="Pipeline runs",
                left=[pipeline_metric("ExecutionSucceeded"), pipeline_metric("ExecutionFailed")],
                width=8,
            ),
            cw.GraphWidget(title="Run duration (ms)", left=[pipeline_metric("ExecutionDuration", "Average")], width=8),
            cw.GraphWidget(
                title="Rows validated / written",
                left=[job_metric("RowsValidated"), job_metric("RowsWritten")],
                right=[job_metric("ValidationFailed")],
                width=8,
            ),
        )
        dashboard.add_widgets(
            cw.GraphWidget(
                title="Trigger Lambda",
                left=[starter.metric_invocations(), starter.metric_errors()],
                width=12,
            ),
            cw.AlarmStatusWidget(title="Alarms", alarms=[starter_errors], width=12),
        )

        # ---------- Athena ----------
        athena.CfnWorkGroup(
            self,
            "AthenaWorkGroup",
            name=f"orders-snapshot-{env_name}",
            description="Query the orders snapshot table",
            recursive_delete_option=True,
            state="ENABLED",
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                enforce_work_group_configuration=True,
                engine_version=athena.CfnWorkGroup.EngineVersionProperty(
                    selected_engine_version="Athena engine version 3"
                ),
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=artifacts.s3_url_for_object("athena-results/")
                ),
            ),
        )

        # ---------- Cost guard ----------
        if alert_email:
            budgets.CfnBudget(
                self,
                "MonthlyBudget",
                budget=budgets.CfnBudget.BudgetDataProperty(
                    budget_name=f"orders-snapshot-{env_name}-monthly",
                    budget_type="COST",
                    time_unit="MONTHLY",
                    budget_limit=budgets.CfnBudget.SpendProperty(amount=monthly_budget_usd, unit="USD"),
                ),
                notifications_with_subscribers=[
                    budgets.CfnBudget.NotificationWithSubscribersProperty(
                        notification=budgets.CfnBudget.NotificationProperty(
                            notification_type=kind, comparison_operator="GREATER_THAN", threshold=pct
                        ),
                        subscribers=[
                            budgets.CfnBudget.SubscriberProperty(subscription_type="EMAIL", address=alert_email)
                        ],
                    )
                    for kind, pct in (("ACTUAL", 80), ("FORECASTED", 100))
                ],
            )

        # ---------- Outputs ----------
        CfnOutput(self, "LandingBucketName", value=landing.bucket_name)
        CfnOutput(self, "DropFilesHere", value=landing.s3_url_for_object(INCOMING_PREFIX))
        CfnOutput(self, "PipelineName", value=pipeline_name)
        CfnOutput(self, "IcebergTable", value=f"{glue_db_name}.{table_name}")
        CfnOutput(self, "AthenaWorkGroupName", value=f"orders-snapshot-{env_name}")
        CfnOutput(
            self,
            "DashboardUrl",
            value=f"https://{self.region}.console.aws.amazon.com/cloudwatch/home?region={self.region}"
            f"#dashboards/dashboard/orders-snapshot-{env_name}",
        )

    @staticmethod
    def _colon_arn():
        from aws_cdk import ArnFormat

        return ArnFormat.COLON_RESOURCE_NAME
