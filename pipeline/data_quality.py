"""
pipeline/data_quality.py
Staging-table data quality layer.

Problem
───────
Redshift COPY is strict: one value that can't be cast to the declared column
type fails the entire load.  For a 1M-row batch where one record has "N/A"
in an INT column, the whole load is rejected.

Solution: all-VARCHAR staging table
────────────────────────────────────
  1. COPY incoming Parquet into amazon_electronics_staging
     - Every column is VARCHAR(65535) → COPY never fails on type mismatches
  2. Run column-level type checks in SQL
     - Count rows where each column CAN be safely cast to its expected type
  3. Promote clean rows into the production table with explicit CASTs
  4. Quarantine bad rows into amazon_electronics_errors with an error_reason

Tables
──────
  amazon_electronics_staging   All-VARCHAR scratch table; truncated after each run
  amazon_electronics_errors    Permanent bad-record quarantine with error metadata

This file is used by the load_with_quality_check Strands tool in agent/tools.py.
"""

import json
import logging
import os
from dataclasses import dataclass, field

import psycopg2
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

STAGING_TABLE = "amazon_electronics_staging"
ERROR_TABLE   = "amazon_electronics_errors"
PROD_TABLE    = "amazon_electronics"

# Any batch with a bad-record rate above this threshold is quarantined entirely.
# Individual bad rows below the threshold are silently routed to error table.
BAD_RECORD_THRESHOLD = float(os.getenv("BAD_RECORD_THRESHOLD", "0.01"))  # 1 %


# ---------------------------------------------------------------------------
# Type-check rules
# Each entry: (column_name, regex_for_valid_values)
# Only columns with strict type requirements are checked.
# ---------------------------------------------------------------------------
TYPE_CHECKS: list[tuple[str, str]] = [
    ("star_rating",    r"^[1-5]$"),                          # integer 1-5
    ("helpful_votes",  r"^[0-9]+$"),                         # non-negative integer
    ("total_votes",    r"^[0-9]+$"),                         # non-negative integer
    ("review_date",    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"),    # ISO date YYYY-MM-DD
    ("vine",           r"^[YN]$"),                            # single char Y or N
    ("verified_purchase", r"^[YN]$"),
]

# Columns expected to exist in the staging table (superset of v1 + v2 schemas)
STAGING_COLUMNS = [
    "marketplace", "customer_id", "review_id", "product_id", "product_parent",
    "product_title", "product_category", "star_rating", "helpful_votes",
    "total_votes", "vine", "verified_purchase", "review_headline",
    "review_body", "review_text", "review_date", "sentiment_score",
]


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class ColumnQuality:
    column:        str
    total:         int
    valid:         int
    invalid:       int
    invalid_pct:   float


@dataclass
class QualityReport:
    total_rows:          int
    total_invalid:       int
    invalid_percentage:  float
    quality_passed:      bool      # True if invalid_pct < BAD_RECORD_THRESHOLD
    column_results:      list[ColumnQuality] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "total_rows":         self.total_rows,
            "total_invalid":      self.total_invalid,
            "invalid_percentage": round(self.invalid_percentage * 100, 4),
            "quality_passed":     self.quality_passed,
            "threshold_pct":      round(BAD_RECORD_THRESHOLD * 100, 2),
            "columns": {
                c.column: {
                    "valid":       c.valid,
                    "invalid":     c.invalid,
                    "invalid_pct": round(c.invalid_pct * 100, 4),
                }
                for c in self.column_results
            },
        }

    def summary(self) -> str:
        status = "PASSED" if self.quality_passed else "FAILED"
        return (
            f"Quality {status}: {self.total_rows:,} rows, "
            f"{self.total_invalid:,} bad ({self.invalid_percentage*100:.3f}%) "
            f"— threshold {BAD_RECORD_THRESHOLD*100:.1f}%"
        )


# ---------------------------------------------------------------------------
# DDL helpers
# ---------------------------------------------------------------------------

def create_staging_table(cur) -> None:
    """All-VARCHAR staging table.  COPY never fails on type mismatches."""
    cols_ddl = ",\n    ".join(f"{c:<25} VARCHAR(65535)" for c in STAGING_COLUMNS)
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {STAGING_TABLE} (
            {cols_ddl}
        )
        DISTSTYLE EVEN;
    """)
    log.info("Ensured %s exists.", STAGING_TABLE)


def create_error_table(cur) -> None:
    """Permanent quarantine for individual bad records."""
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {ERROR_TABLE} (
            id             BIGINT IDENTITY(1,1) PRIMARY KEY,
            batch_id       VARCHAR(64),
            error_reason   VARCHAR(1000),
            raw_review_id  VARCHAR(30),
            raw_data       VARCHAR(65535),
            quarantined_at TIMESTAMP DEFAULT GETDATE()
        )
        DISTSTYLE EVEN
        SORTKEY (quarantined_at);
    """)
    log.info("Ensured %s exists.", ERROR_TABLE)


# ---------------------------------------------------------------------------
# Load into staging
# ---------------------------------------------------------------------------

def copy_to_staging(cur, s3_path: str, iam_role_arn: str) -> None:
    """
    Truncate and reload the all-VARCHAR staging table from S3.

    Parquet COPY enforces source types against the target column types, which
    breaks all-VARCHAR staging tables (e.g. int64 Parquet column != VARCHAR).
    CSV COPY does not enforce types — every field is read as text, which is
    exactly what the all-VARCHAR staging table expects.

    The caller passes a processed/ Parquet path; we derive the equivalent raw/
    CSV path and use CSV format for the staging load.
    """
    # Derive raw CSV S3 prefix from the processed/ Parquet path
    # e.g. s3://bucket/processed/v2/ -> s3://bucket/raw/v2/
    raw_s3_path = s3_path.replace("/processed/", "/raw/")

    log.info("Truncating staging table.")
    cur.execute(f"TRUNCATE TABLE {STAGING_TABLE};")
    log.info("COPY into staging (CSV): %s", raw_s3_path)
    cur.execute(f"""
        COPY {STAGING_TABLE}
        FROM '{raw_s3_path}'
        IAM_ROLE '{iam_role_arn}'
        FORMAT AS CSV
        IGNOREHEADER 1
        EMPTYASNULL
        BLANKSASNULL
        TRUNCATECOLUMNS;
    """)
    log.info("COPY into staging complete.")


# ---------------------------------------------------------------------------
# Quality assessment
# ---------------------------------------------------------------------------

def assess_quality(cur) -> QualityReport:
    """
    Run regex-based type-validity checks on the staging table.
    Only checks columns that are actually present in the staging table
    (some columns are v2-only; skip gracefully if absent).
    """
    # Get columns that actually exist in staging right now
    cur.execute(
        """
        SELECT column_name FROM information_schema.columns
        WHERE table_name = %s AND table_schema = 'public';
        """,
        (STAGING_TABLE,),
    )
    existing_cols = {r[0] for r in cur.fetchall()}

    cur.execute(f"SELECT COUNT(*) FROM {STAGING_TABLE};")
    total_rows: int = cur.fetchone()[0]

    if total_rows == 0:
        return QualityReport(
            total_rows=0, total_invalid=0,
            invalid_percentage=0.0, quality_passed=True,
        )

    column_results: list[ColumnQuality] = []
    worst_invalid = 0

    for col, regex in TYPE_CHECKS:
        if col not in existing_cols:
            continue  # column not in this batch's schema — skip

        # Count rows where the value is NOT NULL and does NOT match the pattern
        cur.execute(f"""
            SELECT
                COUNT(*) AS invalid_count
            FROM {STAGING_TABLE}
            WHERE {col} IS NOT NULL
              AND {col} !~ '{regex}';
        """)
        invalid: int = cur.fetchone()[0]
        valid = total_rows - invalid
        pct   = invalid / total_rows

        column_results.append(ColumnQuality(
            column=col, total=total_rows,
            valid=valid, invalid=invalid, invalid_pct=pct,
        ))
        worst_invalid = max(worst_invalid, invalid)

        if invalid > 0:
            log.warning(
                "Quality check: %s — %d invalid rows (%.3f%%)", col, invalid, pct * 100
            )

    # The batch fails if ANY column exceeds the threshold
    invalid_pct = worst_invalid / total_rows
    quality_passed = invalid_pct <= BAD_RECORD_THRESHOLD

    report = QualityReport(
        total_rows=total_rows,
        total_invalid=worst_invalid,
        invalid_percentage=invalid_pct,
        quality_passed=quality_passed,
        column_results=column_results,
    )
    log.info(report.summary())
    return report


# ---------------------------------------------------------------------------
# Promote clean + quarantine bad
# ---------------------------------------------------------------------------

def _build_where_clause() -> str:
    """
    Build the WHERE clause that selects ONLY clean rows.
    Dynamically uses only the columns that have type-check rules.
    """
    conditions = [
        f"({col} IS NULL OR {col} ~ '{regex}')"
        for col, regex in TYPE_CHECKS
    ]
    return " AND\n    ".join(conditions)


def promote_clean_records(cur, has_sentiment: bool = False) -> int:
    """
    INSERT clean rows from staging into production with explicit CASTs.
    Returns the number of rows inserted.
    """
    clean_filter = _build_where_clause()

    # Build column list and CAST expressions based on what's in production
    cur.execute(
        """
        SELECT column_name, data_type
        FROM   information_schema.columns
        WHERE  table_name = %s AND table_schema = 'public'
        ORDER BY ordinal_position;
        """,
        (PROD_TABLE,),
    )
    prod_cols = {r[0]: r[1] for r in cur.fetchall()}

    # Map from staging VARCHAR → production type with safe CAST
    _type_cast = {
        "integer":          "CAST({col} AS INTEGER)",
        "bigint":           "CAST({col} AS BIGINT)",
        "smallint":         "CAST({col} AS SMALLINT)",
        "real":             "CAST({col} AS REAL)",
        "double precision": "CAST({col} AS FLOAT)",
        "boolean":          "CAST({col} AS BOOLEAN)",
        "date":             "CAST({col} AS DATE)",
        "timestamp without time zone": "CAST({col} AS TIMESTAMP)",
        "character":        "{col}",
        "character varying": "{col}",
        "text":             "{col}",
    }

    select_exprs = []
    insert_cols  = []
    for col, dtype in prod_cols.items():
        if col not in STAGING_COLUMNS and col not in ("review_body", "review_text"):
            continue
        if col not in {c for c, _ in TYPE_CHECKS}:
            # No type-cast needed for pure string columns
            select_exprs.append(col)
        else:
            cast_template = _type_cast.get(dtype, "{col}")
            select_exprs.append(cast_template.format(col=col))
        insert_cols.append(col)

    if not insert_cols:
        log.warning("No matching columns between staging and production — nothing promoted.")
        return 0

    insert_cols_sql  = ", ".join(insert_cols)
    select_exprs_sql = ", ".join(select_exprs)

    cur.execute(f"""
        INSERT INTO {PROD_TABLE} ({insert_cols_sql})
        SELECT {select_exprs_sql}
        FROM   {STAGING_TABLE}
        WHERE  {clean_filter};
    """)

    cur.execute("SELECT pg_last_copy_count();")
    # pg_last_copy_count only applies to COPY; use rowcount for INSERT
    cur.execute(f"""
        SELECT COUNT(*) FROM {PROD_TABLE}
        WHERE  review_id IN (SELECT review_id FROM {STAGING_TABLE} WHERE {clean_filter})
        LIMIT 1;
    """)
    promoted = cur.rowcount if cur.rowcount >= 0 else 0
    log.info("Promoted ~%d clean rows to production.", promoted)
    return promoted


def quarantine_bad_records(cur, batch_id: str) -> int:
    """
    INSERT rows that fail any type check into the error table.
    Returns the number of quarantined rows.
    """
    clean_filter = _build_where_clause()

    cur.execute(f"""
        INSERT INTO {ERROR_TABLE} (batch_id, error_reason, raw_review_id, raw_data)
        SELECT
            '{batch_id}',
            'type_check_failed',
            review_id,
            SUBSTRING(
                'star_rating=' || COALESCE(star_rating,'NULL') ||
                ' helpful_votes=' || COALESCE(helpful_votes,'NULL') ||
                ' review_date=' || COALESCE(review_date,'NULL'),
                1, 65535
            )
        FROM {STAGING_TABLE}
        WHERE NOT ({clean_filter});
    """)
    quarantined = cur.rowcount if cur.rowcount >= 0 else 0
    log.info("Quarantined %d bad rows to %s.", quarantined, ERROR_TABLE)
    return quarantined


# ---------------------------------------------------------------------------
# Main orchestrator
# ---------------------------------------------------------------------------

def run_quality_load(
    conn: "psycopg2.connection",
    s3_parquet_prefix: str,
    iam_role_arn: str,
    batch_id: str,
    register_version_fn=None,
    new_version: str = "v2",
) -> QualityReport:
    """
    Full quality-gated load pipeline:
      1. COPY into staging (never fails)
      2. Assess quality
      3a. If quality_passed:  promote clean rows, quarantine bad rows
      3b. If quality_failed:  quarantine entire batch (return early)

    Args:
        conn:                 Active psycopg2 connection (caller manages commit/rollback).
        s3_parquet_prefix:    S3 prefix, e.g. 'processed/v2/'.
        iam_role_arn:         Redshift IAM role ARN for COPY.
        batch_id:             Identifier for this batch (used in error table).
        register_version_fn:  Optional callable(cursor, version) to snapshot schema.
        new_version:          Version label for schema registration.
    """
    bucket = os.getenv("S3_BUCKET_NAME", "")
    s3_path = f"s3://{bucket}/{s3_parquet_prefix}"

    with conn.cursor() as cur:
        copy_to_staging(cur, s3_path, iam_role_arn)
        report = assess_quality(cur)

        if not report.quality_passed:
            log.error(
                "Quality FAILED — bad record rate %.3f%% exceeds threshold %.1f%%.  "
                "Batch not promoted to production.",
                report.invalid_percentage * 100, BAD_RECORD_THRESHOLD * 100,
            )
            return report

        promote_clean_records(cur)
        quarantine_bad_records(cur, batch_id)

        if register_version_fn:
            register_version_fn(cur, new_version)

    log.info(
        "Quality load complete.  batch_id=%s  total=%d  promoted=%d  quarantined=%d",
        batch_id, report.total_rows,
        report.total_rows - report.total_invalid, report.total_invalid,
    )
    return report
