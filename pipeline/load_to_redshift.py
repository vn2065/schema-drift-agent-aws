"""
load_to_redshift.py
Loads the baseline (v1) Parquet data into a single production table and
registers its schema as version 'v1' in the schema_registry.

Design: one table, schema versioned over time
─────────────────────────────────────────────
  amazon_electronics    — production table (starts on v1 schema)
  schema_registry       — append-only version log (agent reads as baseline)
  agent_audit_log       — immutable record of every decision the agent makes

The v2 Parquet data intentionally stays in S3 after this step.
The drift agent is the gate between S3 and Redshift for v2:
  1. It inspects the incoming Parquet schema before loading.
  2. It checks downstream dependencies for any changed/dropped columns.
  3. It remediates if safe (ALTER TABLE) or quarantines if risky.
  4. It loads v2 only after a safe remediation and registers the new version.

Every action and reasoning step is written to agent_audit_log for auditability.
"""

import json
import logging
import os
import sys

import psycopg2
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

REGISTRY_TABLE = "schema_registry"
AUDIT_TABLE    = "agent_audit_log"
PROD_TABLE     = "amazon_electronics"

# Imported here so setup creates them on first run
from pipeline.data_quality import (
    STAGING_TABLE,
    ERROR_TABLE,
    create_staging_table,
    create_error_table,
)


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------

def _get_conn() -> "psycopg2.connection":
    return psycopg2.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.getenv("REDSHIFT_PORT", "5439")),
        dbname=os.environ["REDSHIFT_DB_NAME"],
        user=os.environ["REDSHIFT_MASTER_USER"],
        password=os.environ["REDSHIFT_MASTER_PASSWORD"],
        sslmode="require",
        connect_timeout=30,
    )


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------

def _create_registry(cur) -> None:
    """Append-only schema version log — never updated or deleted."""
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {REGISTRY_TABLE} (
            id            BIGINT IDENTITY(1,1) PRIMARY KEY,
            table_name    VARCHAR(256)   NOT NULL,
            version       VARCHAR(64)    NOT NULL,
            schema_json   VARCHAR(65535) NOT NULL,
            registered_at TIMESTAMP      DEFAULT GETDATE()
        );
    """)
    log.info("Ensured %s exists.", REGISTRY_TABLE)


def _create_audit_log(cur) -> None:
    """
    Immutable record of every drift detection cycle.
    The agent writes one row per run via the log_agent_action tool.
    Useful for: compliance, incident post-mortems, agent tuning.
    """
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
            id               BIGINT IDENTITY(1,1) PRIMARY KEY,
            run_id           VARCHAR(64)    NOT NULL,
            table_name       VARCHAR(256)   NOT NULL,
            drift_detected   BOOLEAN        NOT NULL,
            severity         VARCHAR(20),
            drift_summary    VARCHAR(65535),
            dependencies     VARCHAR(65535),
            action_taken     VARCHAR(65535),
            ddl_executed     VARCHAR(65535),
            agent_reasoning  VARCHAR(65535),
            outcome          VARCHAR(20),
            logged_at        TIMESTAMP DEFAULT GETDATE()
        );
    """)
    log.info("Ensured %s exists.", AUDIT_TABLE)


def _create_production_table(cur) -> None:
    """
    Baseline v1 schema.
    The agent will ALTER this table when it detects safe drift and
    confirms there are no downstream dependencies on the changed columns.
    """
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {PROD_TABLE} (
            marketplace       VARCHAR(10),
            customer_id       VARCHAR(20),
            review_id         VARCHAR(30)    NOT NULL,
            product_id        VARCHAR(20),
            product_parent    VARCHAR(20),
            product_title     VARCHAR(1000),
            product_category  VARCHAR(100),
            star_rating       INT,
            helpful_votes     INT,
            total_votes       INT,
            vine              CHAR(1),
            verified_purchase CHAR(1),
            review_headline   VARCHAR(500),
            review_body       VARCHAR(65535),
            review_date       DATE
        )
        DISTSTYLE EVEN
        SORTKEY (review_date);
    """)
    log.info("Ensured %s exists (v1 schema).", PROD_TABLE)


# ---------------------------------------------------------------------------
# Load + registry helpers
# ---------------------------------------------------------------------------

def _already_loaded(cur, table: str, version: str) -> bool:
    cur.execute(
        f"SELECT 1 FROM {REGISTRY_TABLE} WHERE table_name = %s AND version = %s LIMIT 1;",
        (table, version),
    )
    return cur.fetchone() is not None


def _copy_from_s3(cur, table: str, s3_path: str, iam_role_arn: str) -> None:
    log.info("COPY %s  FROM  %s", table, s3_path)
    cur.execute(f"""
        COPY {table}
        FROM '{s3_path}'
        IAM_ROLE '{iam_role_arn}'
        FORMAT AS PARQUET;
    """)
    log.info("COPY complete: %s", table)


def _get_live_schema(cur, table_name: str) -> dict:
    cur.execute(
        """
        SELECT column_name, data_type, character_maximum_length
        FROM   information_schema.columns
        WHERE  table_name   = %s
          AND  table_schema = 'public'
        ORDER BY ordinal_position;
        """,
        (table_name,),
    )
    return {r[0]: {"type": r[1], "max_length": r[2]} for r in cur.fetchall()}


def _register_schema(cur, table_name: str, version: str, schema: dict) -> None:
    cur.execute(
        f"INSERT INTO {REGISTRY_TABLE} (table_name, version, schema_json) VALUES (%s, %s, %s);",
        (table_name, version, json.dumps(schema)),
    )
    log.info(
        "Registered schema: table=%s  version=%s  columns=%d",
        table_name, version, len(schema),
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    bucket       = os.environ["S3_BUCKET_NAME"]
    iam_role_arn = os.environ.get("REDSHIFT_ROLE_ARN", "")

    if not iam_role_arn:
        log.error("REDSHIFT_ROLE_ARN is not set. Run 'python run.py setup' first.")
        sys.exit(1)

    v1_s3 = f"s3://{bucket}/processed/v1/"

    conn = _get_conn()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            _create_registry(cur)
            _create_audit_log(cur)
            _create_production_table(cur)
            create_staging_table(cur)   # all-VARCHAR; used by quality-gated loads
            create_error_table(cur)     # permanent bad-record quarantine

            if _already_loaded(cur, PROD_TABLE, "v1"):
                log.info("v1 already loaded into '%s' — skipping COPY.", PROD_TABLE)
            else:
                _copy_from_s3(cur, PROD_TABLE, v1_s3, iam_role_arn)
                v1_schema = _get_live_schema(cur, PROD_TABLE)
                _register_schema(cur, PROD_TABLE, "v1", v1_schema)

        conn.commit()
        log.info("Baseline load complete.  Table '%s' is now at schema v1.", PROD_TABLE)
        log.info(
            "v2 data is waiting at s3://%s/processed/v2/\n"
            "Run 'python run.py agent' to let the drift agent inspect, "
            "check dependencies, remediate, and load it.",
            bucket,
        )
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
