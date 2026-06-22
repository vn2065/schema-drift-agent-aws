"""
deploy/push_to_ecr.py
Build the Docker image and push to Amazon ECR.

Usage:
    python deploy/push_to_ecr.py [--tag latest]

What it does:
    1. Creates an ECR repository named 'schema-drift-agent' if it doesn't exist.
    2. Authenticates Docker to ECR (aws ecr get-login-password).
    3. Builds the multi-stage Docker image.
    4. Tags + pushes the image to ECR.
    5. Prints the full image URI to copy into the ECS task definition or
       Bedrock AgentCore deployment.

Prerequisites:
    - Docker Desktop running
    - AWS CLI configured (aws configure)
    - IAM permission: ecr:CreateRepository, ecr:GetAuthorizationToken,
                      ecr:BatchCheckLayerAvailability, ecr:PutImage, etc.
"""

import argparse
import json
import logging
import os
import subprocess
import sys

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

REGION       = os.getenv("AWS_REGION", "us-east-1")
ACCOUNT_ID   = os.getenv("AWS_ACCOUNT_ID", "")
REPO_NAME    = "schema-drift-agent"
IMAGE_NAME   = "schema-drift-agent"


def _get_account_id(sts) -> str:
    return sts.get_caller_identity()["Account"]


def _ensure_ecr_repo(ecr) -> str:
    """Create the ECR repository if it doesn't already exist. Returns its URI."""
    try:
        resp = ecr.create_repository(
            repositoryName=REPO_NAME,
            imageScanningConfiguration={"scanOnPush": True},
            encryptionConfiguration={"encryptionType": "AES256"},
        )
        uri = resp["repository"]["repositoryUri"]
        log.info("Created ECR repository: %s", uri)
    except ecr.exceptions.RepositoryAlreadyExistsException:
        resp = ecr.describe_repositories(repositoryNames=[REPO_NAME])
        uri = resp["repositories"][0]["repositoryUri"]
        log.info("ECR repository already exists: %s", uri)
    return uri


def _ecr_login(ecr, account_id: str) -> None:
    """Authenticate Docker to ECR."""
    log.info("Authenticating Docker to ECR …")
    token  = ecr.get_authorization_token(registryIds=[account_id])
    b64_token = token["authorizationData"][0]["authorizationToken"]
    import base64
    decoded = base64.b64decode(b64_token).decode("utf-8")
    passwd = decoded.split(":", 1)[1]
    registry = f"{account_id}.dkr.ecr.{REGION}.amazonaws.com"

    result = subprocess.run(
        ["docker", "login", "--username", "AWS", "--password-stdin", registry],
        input=passwd,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        log.error("Docker login failed: %s", result.stderr)
        sys.exit(1)
    log.info("Docker login successful.")


def _build_image(tag: str) -> None:
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    log.info("Building Docker image: %s:%s", IMAGE_NAME, tag)
    result = subprocess.run(
        ["docker", "build", "-t", f"{IMAGE_NAME}:{tag}", "."],
        cwd=project_root,
    )
    if result.returncode != 0:
        log.error("Docker build failed.")
        sys.exit(1)
    log.info("Docker build complete.")


def _push_image(repo_uri: str, tag: str) -> str:
    full_uri = f"{repo_uri}:{tag}"
    log.info("Tagging: %s → %s", f"{IMAGE_NAME}:{tag}", full_uri)
    subprocess.run(["docker", "tag", f"{IMAGE_NAME}:{tag}", full_uri], check=True)

    log.info("Pushing: %s …", full_uri)
    result = subprocess.run(["docker", "push", full_uri])
    if result.returncode != 0:
        log.error("Docker push failed.")
        sys.exit(1)
    log.info("Image pushed: %s", full_uri)
    return full_uri


def main(tag: str = "latest") -> str:
    session    = boto3.Session(region_name=REGION)
    sts        = session.client("sts")
    ecr        = session.client("ecr")

    account_id = ACCOUNT_ID or _get_account_id(sts)
    log.info("AWS Account: %s  Region: %s", account_id, REGION)

    repo_uri  = _ensure_ecr_repo(ecr)
    _ecr_login(ecr, account_id)
    _build_image(tag)
    full_uri  = _push_image(repo_uri, tag)

    print("\n" + "=" * 68)
    print("  IMAGE PUSHED SUCCESSFULLY")
    print("=" * 68)
    print(f"  Image URI : {full_uri}")
    print(f"  Region    : {REGION}")
    print(f"  Account   : {account_id}")
    print("=" * 68)
    print("  Next steps:")
    print("  1. Update IMAGE_URI in deploy/ecs_task_def.json")
    print("  2. Run: python deploy/ecs_deploy.py")
    print("     OR: python deploy/agentcore_deploy.py")
    print("=" * 68)
    return full_uri


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build + push agent Docker image to ECR")
    parser.add_argument("--tag", default="latest", help="Docker image tag (default: latest)")
    args = parser.parse_args()
    main(tag=args.tag)
