"""StrandsOps 2.0 AWS CDK v2 Stack Definition.

Provisions the complete festive-commerce reliability sandbox:
- Public-subnet VPC (zero NAT Gateway cost, zero inbound task security group rules)
- SQS order queue + DLQ and incident queue + DLQ
- DynamoDB orders table (with run_id & status GSIs) and incidents table
- ECS cluster, CloudWatch log groups, healthy + faulty worker task definitions
- Festive order worker Fargate service (desiredCount=1, no native ECS auto-scaling)
- CloudWatch backlog alarm -> EventBridge Rule -> SQS incidents queue (direct policy)
- StrandsOps autonomous agent Fargate service with least-privilege IAM role
- Read-only API Gateway HTTP API + Python Lambda backend
"""
from __future__ import annotations

import os
from pathlib import Path
import aws_cdk as cdk
from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
    Tags,
    aws_apigatewayv2 as apigwv2,
    aws_apigatewayv2_integrations as apigw_integrations,
    aws_cloudwatch as cloudwatch,
    aws_dynamodb as dynamodb,
    aws_ec2 as ec2,
    aws_ecr_assets as ecr_assets,
    aws_ecs as ecs,
    aws_events as events,
    aws_events_targets as targets,
    aws_iam as iam,
    aws_lambda as lambda_,
    aws_logs as logs,
    aws_sqs as sqs,
)
from constructs import Construct

REPO_ROOT = Path(__file__).resolve().parent.parent


class StrandsOpsV2Stack(Stack):
    """All AWS resources for the StrandsOps 2.0 festive commerce hackathon sandbox."""

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        Tags.of(self).add("Project", "StrandsOpsV2")
        Tags.of(self).add("Environment", "HackathonSandbox")
        Tags.of(self).add("ManagedBy", "AWS-CDK")

        # ── 1. Network (Public Subnets Only — Zero NAT Gateway Cost) ─────────
        vpc = ec2.Vpc(
            self,
            "StrandsOpsVpc",
            max_azs=2,
            nat_gateways=0,
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="Public",
                    subnet_type=ec2.SubnetType.PUBLIC,
                    cidr_mask=24,
                )
            ],
        )

        task_sg = ec2.SecurityGroup(
            self,
            "FargateTaskSecurityGroup",
            vpc=vpc,
            description="No inbound rules; outbound AWS API access only",
            allow_all_outbound=True,
        )

        # ── 2. SQS Queues & Dead-Letter Queues ───────────────────────────────
        orders_dlq = sqs.Queue(
            self,
            "FestiveOrdersDlq",
            queue_name="strandops-festive-orders-dlq",
            retention_period=Duration.days(14),
        )
        orders_queue = sqs.Queue(
            self,
            "FestiveOrdersQueue",
            queue_name="strandops-festive-orders",
            visibility_timeout=Duration.seconds(60),
            receive_message_wait_time=Duration.seconds(20),
            dead_letter_queue=sqs.DeadLetterQueue(
                max_receive_count=10,
                queue=orders_dlq,
            ),
        )

        incidents_dlq = sqs.Queue(
            self,
            "IncidentsDlq",
            queue_name="strandops-incidents-dlq",
            retention_period=Duration.days(14),
        )
        incidents_queue = sqs.Queue(
            self,
            "IncidentsQueue",
            queue_name="strandops-incidents",
            visibility_timeout=Duration.seconds(300),
            receive_message_wait_time=Duration.seconds(20),
            dead_letter_queue=sqs.DeadLetterQueue(
                max_receive_count=3,
                queue=incidents_dlq,
            ),
        )

        # ── 3. DynamoDB Tables ───────────────────────────────────────────────
        orders_table = dynamodb.Table(
            self,
            "OrdersTable",
            table_name="strandops-orders",
            partition_key=dynamodb.Attribute(name="order_id", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=RemovalPolicy.DESTROY,
        )
        orders_table.add_global_secondary_index(
            index_name="run_id-index",
            partition_key=dynamodb.Attribute(name="run_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="created_at", type=dynamodb.AttributeType.STRING),
        )
        orders_table.add_global_secondary_index(
            index_name="status-index",
            partition_key=dynamodb.Attribute(name="status", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="updated_at", type=dynamodb.AttributeType.STRING),
        )

        incidents_table = dynamodb.Table(
            self,
            "IncidentsTable",
            table_name="strandops-incidents",
            partition_key=dynamodb.Attribute(name="incident_id", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="item_type", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=RemovalPolicy.DESTROY,
        )

        # ── 4. ECS Cluster & CloudWatch Log Groups ───────────────────────────
        cluster = ecs.Cluster(
            self,
            "StrandsOpsCluster",
            cluster_name="strandops-hackathon",
            vpc=vpc,
            container_insights=True,
        )

        worker_log_group = logs.LogGroup(
            self,
            "WorkerLogGroup",
            log_group_name="/strandops/order-worker",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY,
        )
        agent_log_group = logs.LogGroup(
            self,
            "AgentLogGroup",
            log_group_name="/strandops/agent-worker",
            retention=logs.RetentionDays.ONE_WEEK,
            removal_policy=RemovalPolicy.DESTROY,
        )

        # ── 5. Festive Order Worker Service (No Native Auto-Scaling) ─────────
        worker_image = ecs.ContainerImage.from_asset(
            str(REPO_ROOT / "workload"),
            platform=ecr_assets.Platform.LINUX_AMD64,
            exclude=["**/__pycache__", "*.pyc", ".pytest_cache"],
        )

        worker_execution_role = iam.Role(
            self,
            "WorkerExecutionRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AmazonECSTaskExecutionRolePolicy"
                )
            ],
        )

        worker_task_role = iam.Role(
            self,
            "WorkerTaskRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com"),
        )
        orders_queue.grant_consume_messages(worker_task_role)
        orders_table.grant_read_write_data(worker_task_role)
        worker_task_role.add_to_policy(
            iam.PolicyStatement(
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],
                conditions={"StringEquals": {"cloudwatch:namespace": "StrandsOps/FestiveOrders"}},
            )
        )

        worker_task_def = ecs.FargateTaskDefinition(
            self,
            "WorkerTaskDefinitionHealthy",
            family="festive-order-worker",
            cpu=256,
            memory_limit_mib=512,
            execution_role=worker_execution_role,
            task_role=worker_task_role,
        )
        worker_task_def.add_container(
            "OrderWorkerContainer",
            image=worker_image,
            logging=ecs.LogDrivers.aws_logs(
                log_group=worker_log_group,
                stream_prefix="worker",
            ),
            environment={
                "AWS_REGION": self.region,
                "ORDER_QUEUE_URL": orders_queue.queue_url,
                "ORDERS_TABLE_NAME": orders_table.table_name,
                "WORKER_FAULT_MODE": "healthy",
                "WORKER_REVISION": "v1-healthy",
                "WORKER_PROCESS_DELAY_MS": "450",
            },
        )

        # Register faulty task definition separately for Scenario 2 chaos injection
        faulty_worker_task_def = ecs.FargateTaskDefinition(
            self,
            "WorkerTaskDefinitionFaulty",
            family="festive-order-worker-faulty",
            cpu=256,
            memory_limit_mib=512,
            execution_role=worker_execution_role,
            task_role=worker_task_role,
        )
        faulty_worker_task_def.add_container(
            "OrderWorkerContainerFaulty",
            image=worker_image,
            logging=ecs.LogDrivers.aws_logs(
                log_group=worker_log_group,
                stream_prefix="worker-faulty",
            ),
            environment={
                "AWS_REGION": self.region,
                "ORDER_QUEUE_URL": orders_queue.queue_url,
                "ORDERS_TABLE_NAME": orders_table.table_name,
                "WORKER_FAULT_MODE": "faulty",
                "WORKER_REVISION": "v2-faulty",
                "WORKER_PROCESS_DELAY_MS": "250",
            },
        )

        worker_service = ecs.FargateService(
            self,
            "FestiveOrderWorkerService",
            cluster=cluster,
            service_name="festive-order-worker",
            task_definition=worker_task_def,
            desired_count=1,
            assign_public_ip=True,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
            security_groups=[task_sg],
            circuit_breaker=ecs.DeploymentCircuitBreaker(enable=True, rollback=False),
        )

        # ── 6. CloudWatch Alarms -> EventBridge Rule -> Incidents SQS ─────────
        backlog_alarm = cloudwatch.Alarm(
            self,
            "OrderBacklogAlarm",
            alarm_name="strandops-order-backlog",
            alarm_description="Triggers StrandsOps autonomous agent when festive order backlog >= 30 for 2 minutes.",
            metric=orders_queue.metric_approximate_number_of_messages_visible(
                period=Duration.seconds(60),
                statistic="Maximum",
            ),
            threshold=30,
            evaluation_periods=2,
            datapoints_to_alarm=2,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )

        error_alarm = cloudwatch.Alarm(
            self,
            "OrderProcessingErrorAlarm",
            alarm_name="strandops-order-errors",
            alarm_description="Triggers StrandsOps autonomous agent when worker order processing errors >= 10 in 1 minute.",
            metric=cloudwatch.Metric(
                namespace="StrandsOps/FestiveOrders",
                metric_name="OrderProcessingErrors",
                dimensions_map={"Service": worker_service.service_name},
                period=Duration.seconds(60),
                statistic="Sum",
            ),
            threshold=10,
            evaluation_periods=1,
            datapoints_to_alarm=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )

        alarm_rule = events.Rule(
            self,
            "OrderBacklogAlarmRule",
            rule_name="strandops-backlog-alarm-to-sqs",
            description="Routes CloudWatch Alarm ALARM state directly to strandops-incidents SQS queue",
            event_pattern=events.EventPattern(
                source=["aws.cloudwatch"],
                detail_type=["CloudWatch Alarm State Change"],
                detail={
                    "alarmName": [backlog_alarm.alarm_name, error_alarm.alarm_name],
                    "state": {"value": ["ALARM"]},
                },
            ),
        )
        alarm_rule.add_target(targets.SqsQueue(incidents_queue))

        # Restrict SQS SendMessage strictly to the EventBridge rule ARN
        incidents_queue.add_to_resource_policy(
            iam.PolicyStatement(
                sid="AllowEventBridgeAlarmRuleSend",
                principals=[iam.ServicePrincipal("events.amazonaws.com")],
                actions=["sqs:SendMessage"],
                resources=[incidents_queue.queue_arn],
                conditions={"ArnEquals": {"aws:SourceArn": alarm_rule.rule_arn}},
            )
        )

        # ── 7. StrandsOps Autonomous Agent Fargate Service ───────────────────
        agent_image = ecs.ContainerImage.from_asset(
            str(REPO_ROOT),
            file="Dockerfile.agent",
            platform=ecr_assets.Platform.LINUX_AMD64,
            exclude=[
                ".git",
                ".venv",
                "venv",
                "env",
                "infra",
                "web",
                "tests",
                "docs",
                "scripts",
                "benchmarks",
                "workload",
                ".pytest_cache",
                "**/__pycache__",
                "*.pyc",
                "cdk.out",
                "**/cdk.out",
                "cdk-outputs.json",
                "*.csv",
                "*credentials*",
                ".env",
                ".env.*",
                "*.pem",
                "*.key",
                "*.log",
            ],
        )

        agent_execution_role = iam.Role(
            self,
            "AgentExecutionRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AmazonECSTaskExecutionRolePolicy"
                )
            ],
        )

        agent_task_role = iam.Role(
            self,
            "AgentTaskRole",
            assumed_by=iam.ServicePrincipal("ecs-tasks.amazonaws.com"),
        )
        incidents_queue.grant_consume_messages(agent_task_role)
        orders_queue.grant_send_messages(agent_task_role)
        orders_queue.grant(agent_task_role, "sqs:GetQueueAttributes")
        orders_dlq.grant_consume_messages(agent_task_role)
        orders_dlq.grant(
            agent_task_role,
            "sqs:GetQueueAttributes",
            "sqs:StartMessageMoveTask",
            "sqs:ListMessageMoveTasks",
        )
        orders_table.grant_read_write_data(agent_task_role)
        incidents_table.grant_read_write_data(agent_task_role)

        agent_task_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "cloudwatch:GetMetricData",
                    "cloudwatch:DescribeAlarms",
                ],
                resources=["*"],
            )
        )
        agent_task_role.add_to_policy(
            iam.PolicyStatement(
                actions=["logs:FilterLogEvents", "logs:DescribeLogStreams"],
                resources=[worker_log_group.log_group_arn, f"{worker_log_group.log_group_arn}:*"],
            )
        )
        agent_task_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "ecs:DescribeServices",
                    "ecs:ListTasks",
                    "ecs:DescribeTasks",
                    "ecs:DescribeTaskDefinition",
                    "ecs:ListTaskDefinitions",
                ],
                resources=["*"],
            )
        )
        agent_task_role.add_to_policy(
            iam.PolicyStatement(
                actions=["ecs:UpdateService"],
                resources=[worker_service.service_arn],
            )
        )
        agent_task_role.add_to_policy(
            iam.PolicyStatement(
                actions=["iam:PassRole"],
                resources=[worker_execution_role.role_arn, worker_task_role.role_arn],
            )
        )
        agent_task_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "bedrock:InvokeModel",
                    "bedrock:InvokeModelWithResponseStream",
                ],
                resources=[
                    "arn:aws:bedrock:*::foundation-model/anthropic.*",
                    "arn:aws:bedrock:*::foundation-model/amazon.*",
                    f"arn:aws:bedrock:{self.region}:{self.account}:inference-profile/us.*",
                    f"arn:aws:bedrock:{self.region}:{self.account}:inference-profile/global.*",
                ],
            )
        )

        bedrock_model_id = (
            (os.getenv("BEDROCK_MODEL_ID") or "").strip() or "us.anthropic.claude-sonnet-4-6"
        )
        bedrock_triage_id = (
            (os.getenv("BEDROCK_TRIAGE_MODEL_ID") or "").strip() or "us.anthropic.claude-haiku-4-5-20251001-v1:0"
        )
        for _cfg_model in (bedrock_model_id, bedrock_triage_id):
            if any(m in _cfg_model.lower() for m in ("claude-3-5", "claude-3.5", "claude-3-haiku", "claude-3-sonnet", "claude-3-opus")):
                raise ValueError(f"Retired Bedrock model ID '{_cfg_model}' cannot be deployed to ECS.")

        agent_task_def = ecs.FargateTaskDefinition(
            self,
            "AgentTaskDefinition",
            family="strandsops-agent-worker",
            cpu=512,
            memory_limit_mib=1024,
            execution_role=agent_execution_role,
            task_role=agent_task_role,
        )
        agent_task_def.add_container(
            "StrandsOpsAgentContainer",
            image=agent_image,
            logging=ecs.LogDrivers.aws_logs(
                log_group=agent_log_group,
                stream_prefix="agent",
            ),
            environment={
                "AWS_REGION": self.region,
                "MODEL_PROVIDER": "bedrock",
                "BEDROCK_MODEL_ID": bedrock_model_id,
                "BEDROCK_TRIAGE_MODEL_ID": bedrock_triage_id,
                "CLOUD_BACKEND": "aws",
                "STRANDSOPS_ALLOWED_CLUSTER": cluster.cluster_name,
                "STRANDSOPS_ALLOWED_SERVICE": worker_service.service_name,
                "AWS_ECS_CLUSTER": cluster.cluster_name,
                "AWS_ECS_SERVICE": worker_service.service_name,
                "AWS_SQS_QUEUE_URL": orders_queue.queue_url,
                "AWS_SQS_DLQ_URL": orders_dlq.queue_url,
                "AWS_INCIDENTS_QUEUE_URL": incidents_queue.queue_url,
                "AWS_CLOUDWATCH_LOG_GROUP": worker_log_group.log_group_name,
                "AWS_ORDERS_TABLE": orders_table.table_name,
                "AWS_INCIDENTS_TABLE": incidents_table.table_name,
                "AWS_ALARM_NAME": backlog_alarm.alarm_name,
                "AWS_ERROR_ALARM_NAME": error_alarm.alarm_name,
                "MAX_WORKER_COUNT": "4",
                "MIN_WORKER_COUNT": "1",
                "MAX_SCALE_DELTA": "3",
                "KNOWN_GOOD_TASK_DEFINITION_ARN": worker_task_def.task_definition_arn,
                "APPROVED_TASK_DEFINITION_ARNS": worker_task_def.task_definition_arn,
                "VERIFICATION_CHECKPOINTS": "3",
                "VERIFICATION_INTERVAL_SECONDS": "35",
                "ECS_STABILIZE_TIMEOUT_SECONDS": "120",
                "CANARY_TIMEOUT_SECONDS": "45",
            },
        )

        ecs.FargateService(
            self,
            "StrandsOpsAgentService",
            cluster=cluster,
            service_name="strandsops-agent-worker",
            task_definition=agent_task_def,
            desired_count=1,
            assign_public_ip=True,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PUBLIC),
            security_groups=[task_sg],
        )

        # ── 8. Read-Only API Lambda + API Gateway HTTP API ───────────────────
        api_lambda_role = iam.Role(
            self,
            "ReadOnlyApiLambdaRole",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ],
        )
        orders_table.grant_read_data(api_lambda_role)
        incidents_table.grant_read_data(api_lambda_role)
        orders_queue.grant(api_lambda_role, "sqs:GetQueueAttributes")
        orders_dlq.grant(api_lambda_role, "sqs:GetQueueAttributes")
        api_lambda_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "ecs:DescribeServices",
                    "ecs:DescribeTaskDefinition",
                    "cloudwatch:GetMetricData",
                    "cloudwatch:DescribeAlarms",
                ],
                resources=["*"],
            )
        )
        api_lambda_role.add_to_policy(
            iam.PolicyStatement(
                actions=["logs:FilterLogEvents"],
                resources=[worker_log_group.log_group_arn, f"{worker_log_group.log_group_arn}:*"],
            )
        )

        api_lambda = lambda_.Function(
            self,
            "ReadOnlyDashboardApiLambda",
            function_name="strandops-readonly-api",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.lambda_handler",
            code=lambda_.Code.from_asset(
                str(REPO_ROOT / "infra" / "api"),
                exclude=["**/__pycache__", "*.pyc", ".pytest_cache"],
            ),
            timeout=Duration.seconds(15),
            memory_size=256,
            role=api_lambda_role,
            environment={
                "AWS_ECS_CLUSTER": cluster.cluster_name,
                "AWS_ECS_SERVICE": worker_service.service_name,
                "AWS_SQS_QUEUE_URL": orders_queue.queue_url,
                "AWS_SQS_DLQ_URL": orders_dlq.queue_url,
                "AWS_ORDERS_TABLE": orders_table.table_name,
                "AWS_INCIDENTS_TABLE": incidents_table.table_name,
                "AWS_ALARM_NAME": backlog_alarm.alarm_name,
                "AWS_ERROR_ALARM_NAME": error_alarm.alarm_name,
                "AWS_CLOUDWATCH_LOG_GROUP": worker_log_group.log_group_name,
                "KNOWN_GOOD_TASK_DEFINITION_ARN": worker_task_def.task_definition_arn,
                "CORS_ALLOWED_ORIGINS": os.getenv("CORS_ALLOWED_ORIGINS", "*"),
            },
        )

        raw_cors = os.getenv("CORS_ALLOWED_ORIGINS", "*").strip()
        cors_origins = [o.strip() for o in raw_cors.split(",") if o.strip()] or ["*"]

        http_api = apigwv2.HttpApi(
            self,
            "StrandsOpsReadOnlyHttpApi",
            api_name="strandops-readonly-api",
            cors_preflight=apigwv2.CorsPreflightOptions(
                allow_origins=cors_origins,
                allow_methods=[apigwv2.CorsHttpMethod.GET, apigwv2.CorsHttpMethod.OPTIONS],
                allow_headers=["Content-Type"],
                max_age=Duration.hours(1),
            ),
        )
        if http_api.default_stage is not None:
            cfn_stage = http_api.default_stage.node.default_child
            if isinstance(cfn_stage, apigwv2.CfnStage):
                cfn_stage.default_route_settings = apigwv2.CfnStage.RouteSettingsProperty(
                    throttling_burst_limit=20,
                    throttling_rate_limit=10,
                )
        api_integration = apigw_integrations.HttpLambdaIntegration(
            "ReadOnlyApiIntegration", api_lambda
        )
        for route_path in [
            "/health",
            "/dashboard",
            "/incidents",
            "/incidents/{id}",
            "/incidents/{id}/postmortem",
        ]:
            http_api.add_routes(
                path=route_path,
                methods=[apigwv2.HttpMethod.GET],
                integration=api_integration,
            )

        # ── 9. Stack Outputs ─────────────────────────────────────────────────
        CfnOutput(self, "ClusterName", value=cluster.cluster_name)
        CfnOutput(self, "WorkerServiceName", value=worker_service.service_name)
        CfnOutput(self, "OrdersQueueUrl", value=orders_queue.queue_url)
        CfnOutput(self, "OrdersDlqUrl", value=orders_dlq.queue_url)
        CfnOutput(self, "IncidentsQueueUrl", value=incidents_queue.queue_url)
        CfnOutput(self, "OrdersTableName", value=orders_table.table_name)
        CfnOutput(self, "IncidentsTableName", value=incidents_table.table_name)
        CfnOutput(self, "WorkerLogGroupName", value=worker_log_group.log_group_name)
        CfnOutput(self, "AgentLogGroupName", value=agent_log_group.log_group_name)
        CfnOutput(self, "KnownGoodTaskDefinitionArn", value=worker_task_def.task_definition_arn)
        CfnOutput(self, "FaultyTaskDefinitionArn", value=faulty_worker_task_def.task_definition_arn)
        CfnOutput(self, "AlarmName", value=backlog_alarm.alarm_name)
        CfnOutput(self, "ErrorAlarmName", value=error_alarm.alarm_name)
        CfnOutput(self, "ReadOnlyApiBaseUrl", value=http_api.api_endpoint)
