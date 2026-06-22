"""
infra/setup_aws.py
Provisions all AWS resources required by the schema-drift-agent-aws pipeline.

Resources created (all prefixed with 'schema-drift-demo-')
───────────────────────────────────────────────────────────
  S3 bucket          schema-drift-demo-<suffix>
  IAM role (Glue)    schema-drift-demo-glue-role
  IAM role (RS)      schema-drift-demo-redshift-role
  Redshift cluster   schema-drift-demo-cluster   (dc2.large × 2)
  Redshift SG        schema-drift-demo-sg         (port 5439 inbound)
  Glue database      schema_drift_demo
  Glue job           schema-drift-demo-glue-job   (Python-shell)
  SNS topic          schema-drift-demo-alerts

After setup completes, the script prints the env-var values you need to
copy into your .env file before running the pipeline.

Estimated cost while running: ~$0.50 / hr (dc2.large × 2).
Run 'python run.py teardown' when done to avoid ongoing charges.
"""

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

REGION = os.getenv("AWS_REGION", "us-east-1")
PREFIX = "schema-drift-demo"

BUCKET_NAME       = os.getenv("S3_BUCKET_NAME",        f"{PREFIX}-bucket")
CLUSTER_ID        = os.getenv("REDSHIFT_CLUSTER_ID",   f"{PREFIX}-cluster")
REDSHIFT_DB       = os.getenv("REDSHIFT_DB_NAME",      "schema_drift_db")
REDSHIFT_USER     = os.getenv("REDSHIFT_MASTER_USER",  "admin")
REDSHIFT_PASSWORD = os.environ["REDSHIFT_MASTER_PASSWORD"]
GLUE_JOB_NAME     = os.getenv("GLUE_JOB_NAME",         f"{PREFIX}-glue-job")
GLUE_DB_NAME      = os.getenv("GLUE_DATABASE_NAME",    "schema_drift_demo")
GLUE_ROLE_NAME    = os.getenv("GLUE_ROLE_NAME",         f"{PREFIX}-glue-role")
RS_ROLE_NAME      = os.getenv("REDSHIFT_ROLE_NAME",     f"{PREFIX}-redshift-role")
SG_NAME           = f"{PREFIX}-sg"
SNS_TOPIC_NAME    = f"{PREFIX}-alerts"


# ---------------------------------------------------------------------------
# S3
# ---------------------------------------------------------------------------

def create_s3_bucket(s3) -> str:
    log.info("Creating S3 bucket: %s", BUCKET_NAME)
    try:
        if REGION == "us-east-1":
            s3.create_bucket(Bucket=BUCKET_NAME)
        else:
            s3.create_bucket(
                Bucket=BUCKET_NAME,
                CreateBucketConfiguration={"LocationConstraint": REGION},
            )
        s3.put_bucket_versioning(
            Bucket=BUCKET_NAME,
            VersioningConfiguration={"Status": "Enabled"},
        )
        log.info("S3 bucket created: %s", BUCKET_NAME)
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "BucketAlreadyOwnedByYou":
            log.info("S3 bucket already exists: %s", BUCKET_NAME)
        else:
            raise
    return BUCKET_NAME


# ---------------------------------------------------------------------------
# IAM
# ---------------------------------------------------------------------------

def _create_iam_role(iam, role_name: str, assume_policy: dict, policy_arns: list[str]) -> str:
    try:
        resp = iam.create_role(
            RoleName=role_name,
            AssumeRolePolicyDocument=json.dumps(assume_policy),
            Description=f"{role_name} -schema-drift-demo project",
        )
        role_arn = resp["Role"]["Arn"]
        log.info("Created IAM role: %s", role_arn)
    except iam.exceptions.EntityAlreadyExistsException:
        role_arn = iam.get_role(RoleName=role_name)["Role"]["Arn"]
        log.info("IAM role already exists: %s", role_arn)

    for arn in policy_arns:
        iam.attach_role_policy(RoleName=role_name, PolicyArn=arn)
    return role_arn


def create_glue_role(iam) -> str:
    log.info("Creating Glue IAM role: %s", GLUE_ROLE_NAME)
    assume = {
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": {"Service": "glue.amazonaws.com"},
                       "Action": "sts:AssumeRole"}],
    }
    return _create_iam_role(iam, GLUE_ROLE_NAME, assume, [
        "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole",
        "arn:aws:iam::aws:policy/AmazonS3FullAccess",
    ])


def create_redshift_role(iam) -> str:
    log.info("Creating Redshift IAM role: %s", RS_ROLE_NAME)
    assume = {
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Principal": {"Service": "redshift.amazonaws.com"},
                       "Action": "sts:AssumeRole"}],
    }
    return _create_iam_role(iam, RS_ROLE_NAME, assume, [
        "arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess",
    ])


# ---------------------------------------------------------------------------
# Security Group (Redshift port 5439)
# ---------------------------------------------------------------------------

def _ensure_vpc(ec2) -> str:
    """Return the default VPC ID, creating it if none exists."""
    vpcs = ec2.describe_vpcs(Filters=[{"Name": "isDefault", "Values": ["true"]}])["Vpcs"]
    if vpcs:
        return vpcs[0]["VpcId"]
    log.info("No default VPC found - creating one now (safe and free) ...")
    resp = ec2.create_default_vpc()
    vpc_id = resp["Vpc"]["VpcId"]
    log.info("Default VPC created: %s", vpc_id)
    return vpc_id


def create_redshift_sg(ec2) -> str:
    """Create (or reuse) a security group that allows inbound 5439 from anywhere."""
    log.info("Setting up Redshift security group: %s", SG_NAME)

    vpc_id = _ensure_vpc(ec2)

    # Check for existing SG
    existing = ec2.describe_security_groups(
        Filters=[
            {"Name": "group-name", "Values": [SG_NAME]},
            {"Name": "vpc-id",     "Values": [vpc_id]},
        ]
    )["SecurityGroups"]

    if existing:
        sg_id = existing[0]["GroupId"]
        log.info("Security group already exists: %s (%s)", SG_NAME, sg_id)
        return sg_id

    sg = ec2.create_security_group(
        GroupName=SG_NAME,
        Description="Allows Redshift port 5439 -schema-drift-demo",
        VpcId=vpc_id,
    )
    sg_id = sg["GroupId"]
    ec2.authorize_security_group_ingress(
        GroupId=sg_id,
        IpPermissions=[{
            "IpProtocol": "tcp",
            "FromPort":   5439,
            "ToPort":     5439,
            "IpRanges":   [{"CidrIp": "0.0.0.0/0", "Description": "Redshift public access -restrict in production"}],
        }],
    )
    log.info("Security group created: %s (%s)", SG_NAME, sg_id)
    return sg_id


# ---------------------------------------------------------------------------
# Redshift
# ---------------------------------------------------------------------------

def create_redshift_cluster(rs, sg_id: str, rs_role_arn: str) -> None:
    log.info("Creating Redshift cluster: %s  (ra3.large x 2 -~$0.52/hr)", CLUSTER_ID)
    try:
        rs.create_cluster(
            ClusterIdentifier=CLUSTER_ID,
            NodeType="ra3.large",
            NumberOfNodes=2,
            DBName=REDSHIFT_DB,
            MasterUsername=REDSHIFT_USER,
            MasterUserPassword=REDSHIFT_PASSWORD,
            IamRoles=[rs_role_arn],
            VpcSecurityGroupIds=[sg_id],
            PubliclyAccessible=True,
            Tags=[{"Key": "Project", "Value": PREFIX}],
        )
        log.info("Cluster creation started.  Waiting for 'available' state (~5 min) …")
    except rs.exceptions.ClusterAlreadyExistsFault:
        log.info("Redshift cluster already exists: %s", CLUSTER_ID)
        return

    waiter = rs.get_waiter("cluster_available")
    waiter.wait(
        ClusterIdentifier=CLUSTER_ID,
        WaiterConfig={"Delay": 30, "MaxAttempts": 30},
    )
    log.info("Redshift cluster is available.")


def get_redshift_endpoint(rs) -> tuple[str, int]:
    resp = rs.describe_clusters(ClusterIdentifier=CLUSTER_ID)
    endpoint = resp["Clusters"][0]["Endpoint"]
    return endpoint["Address"], endpoint["Port"]


# ---------------------------------------------------------------------------
# Glue
# ---------------------------------------------------------------------------

def create_glue_database(glue) -> None:
    log.info("Creating Glue database: %s", GLUE_DB_NAME)
    try:
        glue.create_database(DatabaseInput={"Name": GLUE_DB_NAME})
    except glue.exceptions.AlreadyExistsException:
        log.info("Glue database already exists: %s", GLUE_DB_NAME)


def upload_glue_script(s3) -> str:
    script_path = pathlib.Path(__file__).parent.parent / "pipeline" / "glue_job.py"
    s3_key = "scripts/glue_job.py"
    s3.upload_file(str(script_path), BUCKET_NAME, s3_key)
    s3_path = f"s3://{BUCKET_NAME}/{s3_key}"
    log.info("Glue script uploaded → %s", s3_path)
    return s3_path


def create_glue_job(glue, glue_role_arn: str, script_s3_path: str) -> None:
    log.info("Creating Glue Python-shell job: %s", GLUE_JOB_NAME)
    try:
        glue.create_job(
            Name=GLUE_JOB_NAME,
            Role=glue_role_arn,
            Command={
                "Name":           "pythonshell",
                "ScriptLocation": script_s3_path,
                "PythonVersion":  "3",
            },
            DefaultArguments={
                "--input-s3-path":  f"s3://{BUCKET_NAME}/raw/v1/",
                "--output-s3-path": f"s3://{BUCKET_NAME}/processed/v1/",
                "--version":        "v1",
            },
            MaxCapacity=0.0625,
            Description="schema-drift-demo ETL job",
            Tags={"Project": PREFIX},
        )
        log.info("Glue job created: %s", GLUE_JOB_NAME)
    except glue.exceptions.AlreadyExistsException:
        log.info("Glue job already exists: %s", GLUE_JOB_NAME)


# ---------------------------------------------------------------------------
# SNS
# ---------------------------------------------------------------------------

def create_sns_topic(sns) -> str:
    resp = sns.create_topic(
        Name=SNS_TOPIC_NAME,
        Tags=[{"Key": "Project", "Value": PREFIX}],
    )
    arn = resp["TopicArn"]
    log.info("SNS topic ready: %s", arn)
    return arn


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    session = boto3.Session(region_name=REGION)
    s3   = session.client("s3")
    iam  = session.client("iam")
    rs   = session.client("redshift")
    ec2  = session.client("ec2")
    glue = session.client("glue")
    sns  = session.client("sns")

    create_s3_bucket(s3)

    glue_role_arn = create_glue_role(iam)
    rs_role_arn   = create_redshift_role(iam)

    # IAM propagation delay
    log.info("Waiting 15 s for IAM to propagate …")
    time.sleep(15)

    sg_id = create_redshift_sg(ec2)
    create_redshift_cluster(rs, sg_id, rs_role_arn)
    host, port = get_redshift_endpoint(rs)

    create_glue_database(glue)
    script_path = upload_glue_script(s3)
    create_glue_job(glue, glue_role_arn, script_path)

    sns_arn = create_sns_topic(sns)

    # Get Redshift cluster ARN to find the IAM role ARN (for COPY command)
    cluster = rs.describe_clusters(ClusterIdentifier=CLUSTER_ID)["Clusters"][0]
    rs_role_arn_from_cluster = cluster["IamRoles"][0]["IamRoleArn"] if cluster.get("IamRoles") else rs_role_arn

    print("\n" + "=" * 66)
    print("  SETUP COMPLETE -copy these values into your .env file")
    print("=" * 66)
    print(f"S3_BUCKET_NAME={BUCKET_NAME}")
    print(f"REDSHIFT_HOST={host}")
    print(f"REDSHIFT_PORT={port}")
    print(f"REDSHIFT_CLUSTER_ID={CLUSTER_ID}")
    print(f"REDSHIFT_ROLE_ARN={rs_role_arn_from_cluster}")
    print(f"GLUE_ROLE_ARN={glue_role_arn}")
    print(f"SNS_TOPIC_ARN={sns_arn}")
    print("=" * 66)
    print("  WARNING: Cluster costs ~$0.52/hr.  Run teardown when finished.")
    print("=" * 66)


if __name__ == "__main__":
    main()
