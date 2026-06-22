"""
upload_to_s3.py
Uploads the two local CSV files produced by data/download_dataset.py to S3.

S3 layout
─────────
  s3://<bucket>/raw/v1/amazon_electronics_v1_baseline.csv
  s3://<bucket>/raw/v2/amazon_electronics_v2_drifted.csv
"""

import logging
import os
import sys
from pathlib import Path

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

DATA_DIR = Path(__file__).parent.parent / "data"
REGION = os.getenv("AWS_REGION", "us-east-1")
BUCKET = os.environ["S3_BUCKET_NAME"]

# local filename → S3 object key
UPLOADS: dict[str, str] = {
    "amazon_electronics_v1_baseline.csv": "raw/v1/amazon_electronics_v1_baseline.csv",
    "amazon_electronics_v2_drifted.csv":  "raw/v2/amazon_electronics_v2_drifted.csv",
}


def _assert_bucket_exists(s3_client, bucket: str) -> None:
    try:
        s3_client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if code in ("404", "NoSuchBucket"):
            log.error(
                "Bucket '%s' does not exist. Run 'python run.py setup' first.", bucket
            )
            sys.exit(1)
        raise


def upload_file(s3_client, local_path: Path, bucket: str, s3_key: str) -> None:
    size_mb = local_path.stat().st_size / 1_048_576
    log.info(
        "Uploading %-45s  %.1f MB  →  s3://%s/%s",
        local_path.name, size_mb, bucket, s3_key,
    )
    s3_client.upload_file(
        str(local_path),
        bucket,
        s3_key,
        ExtraArgs={"ContentType": "text/csv"},
    )
    log.info("  ✓  s3://%s/%s", bucket, s3_key)


def main() -> None:
    s3 = boto3.client("s3", region_name=REGION)
    _assert_bucket_exists(s3, BUCKET)

    for filename, s3_key in UPLOADS.items():
        local_path = DATA_DIR / filename
        if not local_path.exists():
            log.error(
                "File not found: %s  —  run 'python run.py download' first.", local_path
            )
            sys.exit(1)
        upload_file(s3, local_path, BUCKET, s3_key)

    log.info("All CSVs uploaded to s3://%s/raw/", BUCKET)


if __name__ == "__main__":
    main()
