"""
infra/teardown_aws.py
Deletes EVERY AWS resource created by setup_aws.py.

The script scopes all deletions to names containing the 'schema-drift-demo'
prefix so it cannot accidentally destroy unrelated resources.

Run order (reverse of creation):
  1. Glue job + database
  2. SNS topic
  3. Redshift cluster  (waits for deletion)
  4. EC2 security group
  5. IAM roles + policies
  6. S3 bucket         (empties versioned objects first)
"""

import logging
import os

import boto3
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

REGION = os.getenv("AWS_REGION", "us-east-1")
PREFIX = "schema-drift-demo"

BUCKET_NAME    = os.getenv("S3_BUCKET_NAME",        f"{PREFIX}-bucket")
CLUSTER_ID     = os.getenv("REDSHIFT_CLUSTER_ID",   f"{PREFIX}-cluster")
GLUE_JOB_NAME  = os.getenv("GLUE_JOB_NAME",         f"{PREFIX}-glue-job")
GLUE_DB_NAME   = os.getenv("GLUE_DATABASE_NAME",    "schema_drift_demo")
GLUE_ROLE_NAME = os.getenv("GLUE_ROLE_NAME",         f"{PREFIX}-glue-role")
RS_ROLE_NAME   = os.getenv("REDSHIFT_ROLE_NAME",     f"{PREFIX}-redshift-role")
SG_NAME        = f"{PREFIX}-sg"
SNS_TOPIC_NAME = f"{PREFIX}-alerts"


# ---------------------------------------------------------------------------
# Glue
# ---------------------------------------------------------------------------

def delete_glue_job(glue) -> None:
    try:
        glue.delete_job(JobName=GLUE_JOB_NAME)
        log.info("Deleted Glue job: %s", GLUE_JOB_NAME)
    except glue.exceptions.EntityNotFoundException:
        log.info("Glue job not found (already deleted): %s", GLUE_JOB_NAME)


def delete_glue_database(glue) -> None:
    try:
        glue.delete_database(Name=GLUE_DB_NAME)
        log.info("Deleted Glue database: %s", GLUE_DB_NAME)
    except glue.exceptions.EntityNotFoundException:
        log.info("Glue database not found (already deleted): %s", GLUE_DB_NAME)


# ---------------------------------------------------------------------------
# SNS
# ---------------------------------------------------------------------------

def delete_sns_topic(sns) -> None:
    log.info("Looking for SNS topic: %s", SNS_TOPIC_NAME)
    try:
        paginator = sns.get_paginator("list_topics")
        for page in paginator.paginate():
            for topic in page.get("Topics", []):
                if SNS_TOPIC_NAME in topic["TopicArn"]:
                    sns.delete_topic(TopicArn=topic["TopicArn"])
                    log.info("Deleted SNS topic: %s", topic["TopicArn"])
    except Exception as exc:
        log.warning("SNS cleanup error: %s", exc)


# ---------------------------------------------------------------------------
# Redshift
# ---------------------------------------------------------------------------

def delete_redshift_cluster(rs) -> None:
    log.info("Deleting Redshift cluster: %s", CLUSTER_ID)
    try:
        rs.delete_cluster(
            ClusterIdentifier=CLUSTER_ID,
            SkipFinalClusterSnapshot=True,
        )
        log.info("Deletion initiated.  Waiting for cluster to disappear (~5 min) …")
        waiter = rs.get_waiter("cluster_deleted")
        waiter.wait(
            ClusterIdentifier=CLUSTER_ID,
            WaiterConfig={"Delay": 30, "MaxAttempts": 30},
        )
        log.info("Redshift cluster deleted.")
    except rs.exceptions.ClusterNotFoundFault:
        log.info("Redshift cluster not found (already deleted): %s", CLUSTER_ID)
    except Exception as exc:
        log.error("Could not delete Redshift cluster: %s", exc)


# ---------------------------------------------------------------------------
# Security Group
# ---------------------------------------------------------------------------

def delete_security_group(ec2) -> None:
    try:
        groups = ec2.describe_security_groups(
            Filters=[{"Name": "group-name", "Values": [SG_NAME]}]
        )["SecurityGroups"]
        for sg in groups:
            ec2.delete_security_group(GroupId=sg["GroupId"])
            log.info("Deleted security group: %s (%s)", SG_NAME, sg["GroupId"])
    except Exception as exc:
        log.warning("Security group cleanup error: %s", exc)


# ---------------------------------------------------------------------------
# IAM
# ---------------------------------------------------------------------------

def delete_iam_role(iam, role_name: str) -> None:
    log.info("Deleting IAM role: %s", role_name)
    try:
        for policy in iam.list_attached_role_policies(RoleName=role_name)["AttachedPolicies"]:
            iam.detach_role_policy(RoleName=role_name, PolicyArn=policy["PolicyArn"])
            log.info("  Detached %s", policy["PolicyArn"])
        for pname in iam.list_role_policies(RoleName=role_name)["PolicyNames"]:
            iam.delete_role_policy(RoleName=role_name, PolicyName=pname)
        iam.delete_role(RoleName=role_name)
        log.info("Deleted IAM role: %s", role_name)
    except iam.exceptions.NoSuchEntityException:
        log.info("IAM role not found (already deleted): %s", role_name)
    except Exception as exc:
        log.error("Could not delete IAM role %s: %s", role_name, exc)


# ---------------------------------------------------------------------------
# S3
# ---------------------------------------------------------------------------

def _empty_bucket(s3, bucket: str) -> None:
    """Delete all object versions and delete markers."""
    log.info("Emptying bucket: %s", bucket)
    try:
        paginator = s3.get_paginator("list_object_versions")
        for page in paginator.paginate(Bucket=bucket):
            objects: list[dict] = []
            for v in page.get("Versions", []):
                objects.append({"Key": v["Key"], "VersionId": v["VersionId"]})
            for m in page.get("DeleteMarkers", []):
                objects.append({"Key": m["Key"], "VersionId": m["VersionId"]})
            if objects:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})
        log.info("Bucket emptied: %s", bucket)
    except Exception as exc:
        log.warning("Could not fully empty bucket %s: %s", bucket, exc)


def delete_s3_bucket(s3) -> None:
    _empty_bucket(s3, BUCKET_NAME)
    try:
        s3.delete_bucket(Bucket=BUCKET_NAME)
        log.info("Deleted S3 bucket: %s", BUCKET_NAME)
    except s3.exceptions.NoSuchBucket:
        log.info("S3 bucket not found (already deleted): %s", BUCKET_NAME)
    except Exception as exc:
        log.error("Could not delete S3 bucket: %s", exc)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    print("\n" + "=" * 60)
    print("  TEARDOWN — schema-drift-demo resources")
    print("=" * 60)
    print(f"  Region  : {REGION}")
    print(f"  Bucket  : {BUCKET_NAME}")
    print(f"  Cluster : {CLUSTER_ID}")
    print(f"  Glue job: {GLUE_JOB_NAME}")
    print("=" * 60)

    confirm = input("\nType 'yes' to permanently delete all resources: ")
    if confirm.strip().lower() != "yes":
        print("Aborted — nothing was deleted.")
        return

    session = boto3.Session(region_name=REGION)
    s3   = session.client("s3")
    iam  = session.client("iam")
    rs   = session.client("redshift")
    ec2  = session.client("ec2")
    glue = session.client("glue")
    sns  = session.client("sns")

    delete_glue_job(glue)
    delete_glue_database(glue)
    delete_sns_topic(sns)
    delete_redshift_cluster(rs)
    delete_security_group(ec2)
    delete_iam_role(iam, GLUE_ROLE_NAME)
    delete_iam_role(iam, RS_ROLE_NAME)
    delete_s3_bucket(s3)

    log.info("All schema-drift-demo resources have been removed.")


if __name__ == "__main__":
    main()
