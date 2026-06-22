"""
deploy/ecs_deploy.py
Deploy the schema-drift-agent to Amazon ECS Fargate.

What it does:
    1. Creates (or updates) the ECS task definition from ecs_task_def.json,
       substituting <ACCOUNT_ID> and <REGION> with real values.
    2. Creates a CloudWatch log group for the container logs.
    3. Creates or updates the ECS service on an existing Fargate cluster.
    4. Creates an EventBridge rule to trigger a daily drift check at 06:00 UTC.
    5. Creates an IAM role for the ECS task with the minimum required permissions.

Prerequisites:
    - ECR image pushed (run deploy/push_to_ecr.py first)
    - ECS cluster exists (created by or named 'schema-drift-demo-cluster')
    - Secrets Manager entries populated (see ecs_task_def.json for the ARNs)
    - IAM permissions: ecs:*, iam:PassRole, events:*, logs:*

Usage:
    python deploy/ecs_deploy.py [--image-tag latest]
"""

import argparse
import json
import logging
import os
import pathlib
import time

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

REGION          = os.getenv("AWS_REGION", "us-east-1")
ACCOUNT_ID      = os.getenv("AWS_ACCOUNT_ID", "")
PREFIX          = "schema-drift-demo"
CLUSTER_NAME    = f"{PREFIX}-ecs-cluster"
SERVICE_NAME    = "schema-drift-agent-service"
TASK_FAMILY     = "schema-drift-agent"
LOG_GROUP       = "/ecs/schema-drift-agent"
TASK_DEF_PATH   = pathlib.Path(__file__).parent / "ecs_task_def.json"

# IAM roles for ECS
EXECUTION_ROLE  = f"{PREFIX}-ecs-execution-role"
TASK_ROLE       = f"{PREFIX}-ecs-task-role"


# ---------------------------------------------------------------------------
# IAM
# ---------------------------------------------------------------------------

def _ensure_execution_role(iam, account_id: str) -> str:
    """ECS execution role — allows ECS to pull from ECR and read Secrets Manager."""
    try:
        resp = iam.create_role(
            RoleName=EXECUTION_ROLE,
            AssumeRolePolicyDocument=json.dumps({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"Service": "ecs-tasks.amazonaws.com"},
                    "Action": "sts:AssumeRole",
                }],
            }),
        )
        iam.attach_role_policy(
            RoleName=EXECUTION_ROLE,
            PolicyArn="arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy",
        )
        # Allow reading secrets
        iam.put_role_policy(
            RoleName=EXECUTION_ROLE,
            PolicyName="secrets-access",
            PolicyDocument=json.dumps({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Action": ["secretsmanager:GetSecretValue"],
                    "Resource": f"arn:aws:secretsmanager:{REGION}:{account_id}:secret:schema-drift/*",
                }],
            }),
        )
        log.info("Created ECS execution role: %s", EXECUTION_ROLE)
        return resp["Role"]["Arn"]
    except iam.exceptions.EntityAlreadyExistsException:
        return iam.get_role(RoleName=EXECUTION_ROLE)["Role"]["Arn"]


def _ensure_task_role(iam, account_id: str) -> str:
    """ECS task role — the permissions the agent code itself uses at runtime."""
    try:
        resp = iam.create_role(
            RoleName=TASK_ROLE,
            AssumeRolePolicyDocument=json.dumps({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"Service": "ecs-tasks.amazonaws.com"},
                    "Action": "sts:AssumeRole",
                }],
            }),
        )
        task_role_arn = resp["Role"]["Arn"]
        # Least-privilege policy for the agent
        iam.put_role_policy(
            RoleName=TASK_ROLE,
            PolicyName="agent-runtime",
            PolicyDocument=json.dumps({
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                                   "s3:ListBucket", "s3:HeadBucket"],
                        "Resource": [
                            f"arn:aws:s3:::schema-drift-demo-*",
                            f"arn:aws:s3:::schema-drift-demo-*/*",
                        ],
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"],
                        "Resource": [
                            "arn:aws:bedrock:*::foundation-model/anthropic.*",
                            f"arn:aws:bedrock:*:{account_id}:inference-profile/us.anthropic.*",
                        ],
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["sns:Publish"],
                        "Resource": f"arn:aws:sns:{REGION}:{account_id}:schema-drift-demo-*",
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["cloudwatch:PutMetricData"],
                        "Resource": "*",
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJob"],
                        "Resource": f"arn:aws:glue:{REGION}:{account_id}:job/schema-drift-demo-*",
                    },
                ],
            }),
        )
        log.info("Created ECS task role: %s", TASK_ROLE)
        return task_role_arn
    except iam.exceptions.EntityAlreadyExistsException:
        return iam.get_role(RoleName=TASK_ROLE)["Role"]["Arn"]


# ---------------------------------------------------------------------------
# CloudWatch Logs
# ---------------------------------------------------------------------------

def _ensure_log_group(logs) -> None:
    try:
        logs.create_log_group(logGroupName=LOG_GROUP)
        logs.put_retention_policy(logGroupName=LOG_GROUP, retentionInDays=30)
        log.info("Created CloudWatch log group: %s", LOG_GROUP)
    except logs.exceptions.ResourceAlreadyExistsException:
        log.info("Log group already exists: %s", LOG_GROUP)


# ---------------------------------------------------------------------------
# ECS Cluster
# ---------------------------------------------------------------------------

def _ensure_ecs_cluster(ecs) -> str:
    resp = ecs.describe_clusters(clusters=[CLUSTER_NAME])
    active = [c for c in resp["clusters"] if c["status"] == "ACTIVE"]
    if active:
        log.info("ECS cluster already exists: %s", CLUSTER_NAME)
        return active[0]["clusterArn"]
    resp = ecs.create_cluster(clusterName=CLUSTER_NAME)
    log.info("Created ECS cluster: %s", CLUSTER_NAME)
    return resp["cluster"]["clusterArn"]


# ---------------------------------------------------------------------------
# Task definition
# ---------------------------------------------------------------------------

def _resolve_secret_arns(sm) -> dict[str, str]:
    """Look up the full ARN (with random suffix) for each secret name."""
    secret_names = [
        "schema-drift/redshift-host",
        "schema-drift/redshift-password",
        "schema-drift/redshift-role-arn",
        "schema-drift/s3-bucket",
        "schema-drift/sns-topic-arn",
    ]
    mapping = {}
    for name in secret_names:
        resp = sm.describe_secret(SecretId=name)
        mapping[name] = resp["ARN"]
        log.info("Resolved secret: %s -> %s", name, resp["ARN"])
    return mapping


def _register_task_def(ecs, sm, account_id: str, image_tag: str,
                       exec_role_arn: str, task_role_arn: str) -> str:
    raw = TASK_DEF_PATH.read_text()
    raw = raw.replace("<ACCOUNT_ID>", account_id)
    raw = raw.replace("<REGION>", REGION)
    td  = json.loads(raw)

    # Substitute image tag
    td["containerDefinitions"][0]["image"] = (
        f"{account_id}.dkr.ecr.{REGION}.amazonaws.com/{TASK_FAMILY}:{image_tag}"
    )
    td["executionRoleArn"] = exec_role_arn
    td["taskRoleArn"]      = task_role_arn

    # Resolve secret names to full ARNs (ECS requires the random suffix)
    secret_arns = _resolve_secret_arns(sm)
    for secret_entry in td["containerDefinitions"][0].get("secrets", []):
        name = secret_entry["valueFrom"]
        if name in secret_arns:
            secret_entry["valueFrom"] = secret_arns[name]

    resp = ecs.register_task_definition(**td)
    rev  = resp["taskDefinition"]["taskDefinitionArn"]
    log.info("Registered task definition: %s", rev)
    return rev


# ---------------------------------------------------------------------------
# ECS Service
# ---------------------------------------------------------------------------

def _get_default_subnet_and_sg(ec2) -> tuple[str, str]:
    """Returns (subnet_id, security_group_id) from the default VPC."""
    vpcs     = ec2.describe_vpcs(Filters=[{"Name": "isDefault", "Values": ["true"]}])["Vpcs"]
    vpc_id   = vpcs[0]["VpcId"]
    subnets  = ec2.describe_subnets(
        Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
    )["Subnets"]
    subnet_id = subnets[0]["SubnetId"]

    sgs = ec2.describe_security_groups(
        Filters=[
            {"Name": "group-name", "Values": ["schema-drift-demo-sg"]},
            {"Name": "vpc-id",     "Values": [vpc_id]},
        ]
    )["SecurityGroups"]
    sg_id = sgs[0]["GroupId"] if sgs else ""
    return subnet_id, sg_id


def _deploy_service(ecs, ec2, cluster_arn: str, task_def_arn: str) -> None:
    subnet_id, sg_id = _get_default_subnet_and_sg(ec2)

    network_config = {
        "awsvpcConfiguration": {
            "subnets":        [subnet_id],
            "securityGroups": [sg_id] if sg_id else [],
            "assignPublicIp": "ENABLED",
        }
    }

    # Check if service already exists
    resp = ecs.describe_services(cluster=cluster_arn, services=[SERVICE_NAME])
    active = [s for s in resp["services"] if s["status"] in ("ACTIVE", "DRAINING")]

    if active:
        log.info("Updating existing ECS service: %s", SERVICE_NAME)
        ecs.update_service(
            cluster=cluster_arn,
            service=SERVICE_NAME,
            taskDefinition=task_def_arn,
            forceNewDeployment=True,
        )
    else:
        log.info("Creating ECS service: %s", SERVICE_NAME)
        ecs.create_service(
            cluster=cluster_arn,
            serviceName=SERVICE_NAME,
            taskDefinition=task_def_arn,
            desiredCount=1,
            launchType="FARGATE",
            networkConfiguration=network_config,
            healthCheckGracePeriodSeconds=30,
        )
    log.info("ECS service deployed. Container will be running in ~60 seconds.")


# ---------------------------------------------------------------------------
# EventBridge schedule — daily drift check
# ---------------------------------------------------------------------------

def _create_daily_trigger(events, ec2, account_id: str, cluster_arn: str,
                           task_def_arn: str, exec_role_arn: str) -> None:
    """
    Create an EventBridge rule that triggers a one-off ECS task run
    every day at 06:00 UTC to check for schema drift.
    """
    subnet_id, sg_id = _get_default_subnet_and_sg(ec2)
    rule_name = "schema-drift-daily-check"
    try:
        events.put_rule(
            Name=rule_name,
            ScheduleExpression="cron(0 6 * * ? *)",
            State="ENABLED",
            Description="Daily schema drift check for amazon_electronics pipeline",
        )
        awsvpc_config = {
            "Subnets": [subnet_id],
            "AssignPublicIp": "ENABLED",
        }
        if sg_id:
            awsvpc_config["SecurityGroups"] = [sg_id]

        events.put_targets(
            Rule=rule_name,
            Targets=[{
                "Id":      "schema-drift-agent-task",
                "Arn":     cluster_arn,
                "RoleArn": exec_role_arn,
                "EcsParameters": {
                    "TaskDefinitionArn": task_def_arn,
                    "TaskCount":         1,
                    "LaunchType":        "FARGATE",
                    "NetworkConfiguration": {
                        "awsvpcConfiguration": awsvpc_config,
                    },
                },
                # Override CMD to run the agent command (not the HTTP server)
                "Input": json.dumps({
                    "containerOverrides": [{
                        "name":    "schema-drift-agent",
                        "command": ["python", "run.py", "agent"],
                    }]
                }),
            }],
        )
        log.info("EventBridge daily trigger created: %s (06:00 UTC)", rule_name)
    except Exception as exc:
        log.warning("Could not create EventBridge rule: %s", exc)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main(image_tag: str = "latest") -> None:
    session = boto3.Session(region_name=REGION)
    sts     = session.client("sts")
    iam     = session.client("iam")
    ecs     = session.client("ecs")
    ec2     = session.client("ec2")
    sm      = session.client("secretsmanager")
    logs    = session.client("logs")
    events  = session.client("events")

    account_id    = ACCOUNT_ID or sts.get_caller_identity()["Account"]
    log.info("Deploying to account=%s  region=%s", account_id, REGION)

    _ensure_log_group(logs)
    exec_role_arn = _ensure_execution_role(iam, account_id)
    task_role_arn = _ensure_task_role(iam, account_id)

    log.info("Waiting 10s for IAM roles to propagate …")
    time.sleep(10)

    cluster_arn  = _ensure_ecs_cluster(ecs)
    task_def_arn = _register_task_def(ecs, sm, account_id, image_tag, exec_role_arn, task_role_arn)
    _deploy_service(ecs, ec2, cluster_arn, task_def_arn)
    _create_daily_trigger(events, ec2, account_id, cluster_arn, task_def_arn, exec_role_arn)

    print("\n" + "=" * 68)
    print("  ECS DEPLOYMENT COMPLETE")
    print("=" * 68)
    print(f"  Cluster      : {CLUSTER_NAME}")
    print(f"  Service      : {SERVICE_NAME}")
    print(f"  Task Def     : {task_def_arn}")
    print(f"  Schedule     : daily at 06:00 UTC (schema drift check)")
    print(f"  Logs         : CloudWatch → {LOG_GROUP}")
    print("=" * 68)
    print("  HTTP API will be available at the task's public IP on port 8080.")
    print("  Tip: add an ALB in front for a stable DNS name.")
    print("=" * 68)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Deploy schema-drift-agent to ECS Fargate")
    parser.add_argument("--image-tag", default="latest")
    args = parser.parse_args()
    main(image_tag=args.image_tag)
