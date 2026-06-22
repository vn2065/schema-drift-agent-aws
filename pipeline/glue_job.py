"""
glue_job.py - AWS Glue Python-shell ETL script.

Reads a raw CSV from S3, normalises column types and names, drops empty rows,
then writes the result as Parquet back to S3 under the processed/ prefix.

Types written to Parquet must match the Redshift production table:
  - ID / text columns  -> string  (Parquet BINARY) -> Redshift VARCHAR
  - star_rating etc.   -> int32   (Parquet INT32)  -> Redshift INT
  - review_date        -> date    (Parquet DATE32) -> Redshift DATE

Usage
-----
  python pipeline/glue_job.py \
      --input-s3-path  s3://schema-drift-demo-xxx/raw/v1/ \
      --output-s3-path s3://schema-drift-demo-xxx/processed/v1/ \
      --version v1
"""

import argparse
import io
import logging
import os
import sys

import boto3
import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

# Columns that must be stored as int32 in Parquet (mapped to Redshift INT)
INT_COLUMNS = ("star_rating", "helpful_votes", "total_votes")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _parse_args():
    p = argparse.ArgumentParser(description="Schema-drift-demo Glue ETL job")
    p.add_argument("--input-s3-path",  required=True, help="s3://bucket/prefix/")
    p.add_argument("--output-s3-path", required=True, help="s3://bucket/prefix/")
    p.add_argument("--version", default="v1", help="Schema version label (v1 or v2)")
    # parse_known_args ignores Glue-injected args (--JOB_ID, --JOB_RUN_ID, etc.)
    args, _ = p.parse_known_args()
    return args


# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------

def _split_s3_path(path):
    """Return (bucket, prefix) from an s3://bucket/prefix/ string."""
    stripped = path[len("s3://"):] if path.startswith("s3://") else path
    bucket, _, prefix = stripped.partition("/")
    return bucket, prefix


def _list_csv_keys(s3_client, bucket, prefix):
    paginator = s3_client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".csv"):
                keys.append(obj["Key"])
    return keys


def _read_csv(s3_client, bucket, key):
    log.info("Reading  s3://%s/%s", bucket, key)
    body = s3_client.get_object(Bucket=bucket, Key=key)["Body"]
    # dtype=str prevents pandas from inferring numeric types for ID columns
    return pd.read_csv(body, low_memory=False, dtype=str)


def _write_parquet(df, s3_client, bucket, prefix, part=0):
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow")
    buf.seek(0)
    key = "{prefix}part-{part:04d}.parquet".format(prefix=prefix, part=part)
    s3_client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
    log.info("Wrote    s3://%s/%s  (%d rows, dtypes: %s)", bucket, key, len(df),
             dict(df.dtypes))
    return key


# ---------------------------------------------------------------------------
# Normalisation + type enforcement
# ---------------------------------------------------------------------------

def normalise(df):
    """
    Normalise column names, cast to Redshift-compatible Parquet types, drop empty rows.

    Parquet type requirements (must match Redshift production table):
      - String / VARCHAR cols: object (str) in pandas -> BINARY in Parquet -> VARCHAR in Redshift
      - INT cols:              int32 in pandas -> INT32 in Parquet -> INT in Redshift
      - DATE col:              Python date objects -> DATE32 in Parquet -> DATE in Redshift
    """
    df.columns = [c.lower().strip() for c in df.columns]

    # Cast integer columns to int32 (not int64 -- Redshift INT is 32-bit)
    for col in INT_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype("int32")

    # Cast date column to Python date objects so pyarrow writes DATE32
    for col in ("review_date",):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce").dt.date

    # Cast sentiment_score to float if present (v2 only)
    if "sentiment_score" in df.columns:
        df["sentiment_score"] = pd.to_numeric(
            df["sentiment_score"], errors="coerce"
        ).astype("float32")

    # Ensure all remaining object columns are clean strings (no 'nan' literals)
    for col in df.select_dtypes(include="object").columns:
        df[col] = df[col].where(df[col].notna(), None)

    # Drop rows that are entirely null
    df = df.dropna(how="all")
    return df


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    args = _parse_args()
    region = os.getenv("AWS_REGION", "us-east-1")
    s3 = boto3.client("s3", region_name=region)

    in_bucket, in_prefix   = _split_s3_path(args.input_s3_path)
    out_bucket, out_prefix = _split_s3_path(args.output_s3_path)

    keys = _list_csv_keys(s3, in_bucket, in_prefix)
    if not keys:
        log.error("No CSV files found at s3://%s/%s", in_bucket, in_prefix)
        sys.exit(1)

    log.info("Found %d CSV file(s) to process (version=%s)", len(keys), args.version)

    for i, key in enumerate(keys):
        df = _read_csv(s3, in_bucket, key)
        log.info("  Raw shape: %s  columns: %s", df.shape, df.columns.tolist())

        df = normalise(df)
        log.info("  Normalised shape: %s  dtypes sample: star_rating=%s review_date=%s",
                 df.shape,
                 df["star_rating"].dtype if "star_rating" in df.columns else "N/A",
                 df["review_date"].dtype if "review_date" in df.columns else "N/A")

        _write_parquet(df, s3, out_bucket, out_prefix, part=i)

    log.info("Glue job complete. Version=%s  Files processed=%d", args.version, len(keys))


if __name__ == "__main__":
    main()
