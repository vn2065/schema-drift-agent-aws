"""
deploy/agentcore_deploy.py
Deploy the schema-drift-agent to Amazon Bedrock AgentCore.

Bedrock AgentCore is the managed runtime for AI agents.  It hosts your
containerised agent, handles invocation routing, and provides built-in
observability.

What it does:
    1. Creates (or updates) a Bedrock AgentCore agent runtime.
    2. Associates the ECR image with the runtime.
    3. Creates a memory store for agent state persistence.
    4. Prints the invocation ARN and an example boto3 invocation.

Prerequisites:
    - Docker image pushed to ECR (run deploy/push_to_ecr.py first)
    - IAM permission: bedrock:CreateAgentRuntime, bedrock:UpdateAgentRuntime
    - Bedrock AgentCore available in your region (us-east-1 or us-west-2)

Usage:
    python deploy/agentcore_deploy.py [--image-tag latest]

NOTE: Bedrock AgentCore API names may evolve.  If an API call fails with
      a botocore.exceptions.OperationNotPageableError or NoSuchMethod,
      check the latest AWS documentation and update the service name and
      operation names accordingly.

Documentation:
    https://docs.aws.amazon.com/bedrock/latest/userguide/agents-core.html
"""

import argparse
import json
import logging
import os
import time

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

REGION       = os.getenv("BEDROCK_REGION", os.getenv("AWS_REGION", "us-east-1"))
ACCOUNT_ID   = os.getenv("AWS_ACCOUNT_ID", "")
PREFIX       = "schema-drift-demo"
RUNTIME_NAME = f"{PREFIX}-agent-runtime"
REPO_NAME    = "schema-drift-agent"


def _get_account_id(sts) -> str:
    return sts.get_caller_identity()["Account"]


def _ensure_agentcore_execution_role(iam, account_id: str) -> str:
    """
    IAM role that Bedrock AgentCore assumes to run the container.
    Grants access to ECR (pull image), CloudWatch Logs, and Bedrock.
    """
    role_name = f"{PREFIX}-agentcore-role"
    try:
        resp = iam.create_role(
            RoleName=role_name,
            AssumeRolePolicyDocument=json.dumps({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"Service": "bedrock.amazonaws.com"},
                    "Action": "sts:AssumeRole",
                }],
            }),
            Description="Bedrock AgentCore execution role for schema-drift-agent",
        )
        role_arn = resp["Role"]["Arn"]
        log.info("Created AgentCore role: %s", role_arn)
    except iam.exceptions.EntityAlreadyExistsException:
        role_arn = iam.get_role(RoleName=role_name)["Role"]["Arn"]
        log.info("AgentCore role already exists: %s", role_arn)

    # Attach required policies
    policies = [
        "arn:aws:iam::aws:policy/service-role/AmazonBedrockAgentCoreExecutionRolePolicy",
        "arn:aws:iam::aws:policy/CloudWatchLogsFullAccess",
    ]
    for arn in policies:
        try:
            iam.attach_role_policy(RoleName=role_name, PolicyArn=arn)
        except Exception:
            pass  # Already attached

    # Add S3 + Bedrock access inline
    iam.put_role_policy(
        RoleName=role_name,
        PolicyName="agent-permissions",
        PolicyDocument=json.dumps({
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["s3:*"],
                    "Resource": [
                        f"arn:aws:s3:::{PREFIX}-*",
                        f"arn:aws:s3:::{PREFIX}-*/*",
                    ],
                },
                {
                    "Effect": "Allow",
                    "Action": ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"],
                    "Resource": f"arn:aws:bedrock:{REGION}::foundation-model/*",
                },
                {
                    "Effect": "Allow",
                    "Action": ["sns:Publish"],
                    "Resource": f"arn:aws:sns:{REGION}:{account_id}:{PREFIX}-*",
                },
                {
                    "Effect": "Allow",
                    "Action": ["cloudwatch:PutMetricData"],
                    "Resource": "*",
                },
            ],
        }),
    )
    return role_arn


def _create_or_update_runtime(bedrock_agentcore, account_id: str,
                               image_tag: str, role_arn: str) -> dict:
    """
    Create or update the Bedrock AgentCore agent runtime.

    The runtime wraps the Docker container and exposes it as a managed
    agent endpoint.  The container must implement:
      GET /health   — liveness check
      POST /invoke  — agent invocation
    """
    ecr_image_uri = (
        f"{account_id}.dkr.ecr.{REGION}.amazonaws.com/"
        f"{REPO_NAME}:{image_tag}"
    )
    log.info("Creating AgentCore runtime with image: %s", ecr_image_uri)

    # Environment variables passed to the container at runtime
    env_vars = {
        "AWS_REGION":           REGION,
        "BEDROCK_REGION":       REGION,
        "BEDROCK_ENABLE_CACHE": "true",
        "CLOUDWATCH_NAMESPACE": "SchemaDriftAgent/Pipeline",
        "BAD_RECORD_THRESHOLD": "0.01",
    }

    runtime_config = {
        "agentRuntimeName": RUNTIME_NAME,
        "description":      "AI-powered schema drift detection for amazon_electronics pipeline",
        "agentRuntimePayload": {
            "containerConfiguration": {
                "containerUri":  ecr_image_uri,
                "healthCheckEndpoint": "/health",
                "invokeEndpoint":      "/invoke",
                "portMappings": [{"containerPort": 8080, "hostPort": 8080}],
                "environment": [
                    {"name": k, "value": v} for k, v in env_vars.items()
                ],
            }
        },
        "roleArn": role_arn,
        "networkConfiguration": {
            "networkMode": "PUBLIC"
        },
    }

    try:
        resp = bedrock_agentcore.create_agent_runtime(**runtime_config)
        log.info("Created AgentCore runtime: %s", resp.get("agentRuntimeArn", ""))
        return resp
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("ResourceAlreadyExistsException", "ConflictException"):
            log.info("Runtime exists — updating …")
            resp = bedrock_agentcore.update_agent_runtime(
                agentRuntimeName=RUNTIME_NAME,
                agentRuntimePayload=runtime_config["agentRuntimePayload"],
            )
            return resp
        raise


def _print_invocation_example(runtime_arn: str) -> None:
    print("\n" + "=" * 68)
    print("  BEDROCK AGENTCORE DEPLOYMENT COMPLETE")
    print("=" * 68)
    print(f"  Runtime ARN : {runtime_arn}")
    print(f"  Region      : {REGION}")
    print()
    print("  Invoke the agent with boto3:")
    print()
    print("    import boto3, json")
    print("    client = boto3.client('bedrock-agentcore-runtime', region_name='us-east-1')")
    print("    resp   = client.invoke_agent_runtime(")
    print(f"        agentRuntimeArn='{runtime_arn}',")
    print("        payload=json.dumps({")
    print("            'inputText': 'Run drift detection for amazon_electronics',")
    print("            'table_name': 'amazon_electronics',")
    print("            'incoming_s3_prefix': 'processed/v2/',")
    print("            'new_version': 'v2',")
    print("            'use_router': True,")
    print("        }),")
    print("    )")
    print("    print(resp['output'])")
    print()
    print("  Or via the HTTP API (after obtaining the endpoint URL):")
    print("    curl -X POST <endpoint>/invoke \\")
    print("         -H 'Content-Type: application/json' \\")
    print("         -d '{\"inputText\": \"run drift check\", \"table_name\": \"amazon_electronics\"}'")
    print("=" * 68)


def main(image_tag: str = "latest") -> None:
    session = boto3.Session(region_name=REGION)
    sts     = session.client("sts")
    iam     = session.client("iam")

    account_id = ACCOUNT_ID or _get_account_id(sts)
    log.info("Deploying to Bedrock AgentCore: account=%s  region=%s", account_id, REGION)

    role_arn = _ensure_agentcore_execution_role(iam, account_id)
    log.info("Waiting 15s for IAM role to propagate …")
    time.sleep(15)

    # Bedrock AgentCore uses a dedicated boto3 client
    try:
        bedrock_agentcore = session.client("bedrock-agentcore", region_name=REGION)
        resp = _create_or_update_runtime(bedrock_agentcore, account_id, image_tag, role_arn)
        runtime_arn = resp.get("agentRuntimeArn", f"arn:aws:bedrock:{REGION}:{account_id}:agent-runtime/{RUNTIME_NAME}")
        _print_invocation_example(runtime_arn)
    except Exception as exc:
        log.error(
            "AgentCore deployment failed: %s\n"
            "If Bedrock AgentCore is not yet available in your region or account,\n"
            "use ECS Fargate instead: python deploy/ecs_deploy.py",
            exc,
        )
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Deploy to Bedrock AgentCore")
    parser.add_argument("--image-tag", default="latest")
    args = parser.parse_args()
    main(image_tag=args.image_tag)
