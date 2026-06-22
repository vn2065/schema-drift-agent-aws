"""
tools.py
Strands @tool functions for the drift detection agent.

Tool inventory
──────────────
  get_baseline_schema            — last registered schema from schema_registry
  get_current_schema             — live column layout from information_schema
  get_incoming_schema            — infer schema from S3 Parquet metadata (pre-landing)
  compare_schemas                — diff two schemas → drift report with severity
  check_downstream_dependencies  — find views/objects that depend on changed columns
  execute_alter_table            — run DDL on Redshift (guarded: ALTER TABLE only)
  snapshot_schema_for_rollback   — save current DDL to S3 before any ALTER TABLE
  rollback_schema_change         — reverse a DDL change using a saved snapshot
  load_incoming_data             — quality-gated COPY via staging table
  register_schema_version        — append new schema snapshot to schema_registry
  quarantine_data                — move raw S3 file to quarantine/ prefix
  send_drift_alert               — publish to SNS topic
  query_drift_history            — read recent audit log entries for pattern detection
  emit_cloudwatch_metric         — publish custom CloudWatch metric
  log_agent_action               — write decision + reasoning to agent_audit_log
"""

import io
import json
import logging
import os
import uuid
from datetime import datetime, timezone

import boto3
import psycopg2
from dotenv import load_dotenv
from strands import tool

from agent.utils import columns_are_likely_rename, normalize_type, retry

load_dotenv()
log = logging.getLogger(__name__)

REGISTRY_TABLE = "schema_registry"
AUDIT_TABLE    = "agent_audit_log"
PROD_TABLE     = "amazon_electronics"
REGION         = os.getenv("AWS_REGION", "us-east-1")
BUCKET         = os.getenv("S3_BUCKET_NAME", "")
SNS_TOPIC_ARN  = os.getenv("SNS_TOPIC_ARN", "")


# ---------------------------------------------------------------------------
# Internal helpers  (not exposed as tools)
# ---------------------------------------------------------------------------

@retry(max_attempts=3, backoff_base=2.0, exceptions=(psycopg2.OperationalError,))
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


def _names_similar(a: str, b: str) -> bool:
    return columns_are_likely_rename(a, b)


def _classify_severity(
    added: list,
    dropped: list,
    type_changes: list,
    has_dependencies: bool,
) -> str:
    """
    Severity rules:
      CRITICAL — any dependency found on a dropped/renamed/type-changed column
      HIGH     — column dropped or type changed (but no downstream dependency found)
      MEDIUM   — possible column rename (drop + similar add, no dependency)
      LOW      — additive only (new columns, no breakage possible)
    """
    if has_dependencies and (dropped or type_changes):
        return "CRITICAL"
    if dropped or type_changes:
        return "HIGH"
    if added:
        return "LOW"
    return "LOW"


# ---------------------------------------------------------------------------
# Tools
# ---------------------------------------------------------------------------

@tool
def get_baseline_schema(table_name: str) -> str:
    """
    Retrieve the most recently registered baseline schema for a table from
    the schema_registry.

    Returns a JSON string mapping column_name -> {type, max_length}.
    Returns an error JSON if no baseline exists.

    Args:
        table_name: Redshift table name (e.g. 'amazon_electronics').
    """
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT schema_json FROM {REGISTRY_TABLE} "
                "WHERE table_name = %s "
                "ORDER BY registered_at DESC LIMIT 1;",
                (table_name,),
            )
            row = cur.fetchone()
            if not row:
                return json.dumps({"error": f"No registered schema found for '{table_name}'"})
            return row[0]
    finally:
        conn.close()


@tool
def get_current_schema(table_name: str) -> str:
    """
    Query Redshift information_schema for the live column layout of a table.
    Reflects any ALTER TABLE statements already executed in this session.

    Returns a JSON string mapping column_name -> {type, max_length}.

    Args:
        table_name: Redshift table name (e.g. 'amazon_electronics').
    """
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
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
            rows = cur.fetchall()
            if not rows:
                return json.dumps({"error": f"Table '{table_name}' not found or has no columns"})
            return json.dumps({r[0]: {"type": r[1], "max_length": r[2]} for r in rows})
    finally:
        conn.close()


@tool
def get_incoming_schema(s3_parquet_prefix: str) -> str:
    """
    Infer the schema of an incoming batch by reading the metadata of the first
    Parquet file found at the given S3 prefix.  This happens BEFORE the data
    lands in Redshift, so the agent can detect drift proactively.

    Returns a JSON string mapping column_name -> {type, nullable}.
    Returns an error JSON if no Parquet file is found.

    Args:
        s3_parquet_prefix: S3 prefix to search, e.g. 'processed/v2/'.
    """
    import pyarrow.parquet as pq

    if not BUCKET:
        return json.dumps({"error": "S3_BUCKET_NAME not set"})

    s3 = boto3.client("s3", region_name=REGION)
    paginator = s3.get_paginator("list_objects_v2")
    first_key = None
    for page in paginator.paginate(Bucket=BUCKET, Prefix=s3_parquet_prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                first_key = obj["Key"]
                break
        if first_key:
            break

    if not first_key:
        return json.dumps({"error": f"No Parquet files found at s3://{BUCKET}/{s3_parquet_prefix}"})

    try:
        body = s3.get_object(Bucket=BUCKET, Key=first_key)["Body"].read()
        schema = pq.read_schema(io.BytesIO(body))
        result = {
            field.name: {
                "type":     str(field.type),
                "nullable": field.nullable,
            }
            for field in schema
        }
        log.info("Inferred incoming schema from s3://%s/%s: %d columns", BUCKET, first_key, len(result))
        return json.dumps(result)
    except Exception as exc:
        return json.dumps({"error": f"Failed to read Parquet schema: {exc}"})


@tool
def compare_schemas(baseline_json: str, incoming_json: str) -> str:
    """
    Diff a baseline schema against an incoming schema and produce a drift report.

    Detects:
      added_columns    — present in incoming, absent in baseline
      dropped_columns  — present in baseline, absent in incoming
      type_changes     — same name, different data type
      possible_renames — a dropped column + a new column with similar name

    Returns a JSON drift report with 'drift_detected' (bool), 'severity'
    (LOW | MEDIUM | HIGH | CRITICAL), and structured change lists.

    NOTE: severity here does NOT account for downstream dependencies.
    Call check_downstream_dependencies for dropped/renamed/type-changed columns
    BEFORE finalising severity and taking any DDL action.

    Args:
        baseline_json: JSON string from get_baseline_schema.
        incoming_json: JSON string from get_incoming_schema or get_current_schema.
    """
    baseline: dict = json.loads(baseline_json)
    incoming: dict = json.loads(incoming_json)

    if "error" in baseline:
        return json.dumps({"error": f"Baseline error: {baseline['error']}"})
    if "error" in incoming:
        return json.dumps({"error": f"Incoming error: {incoming['error']}"})

    b_cols = set(baseline.keys())
    i_cols = set(incoming.keys())

    added   = sorted(i_cols - b_cols)
    dropped = sorted(b_cols - i_cols)

    type_changes = []
    for col in b_cols & i_cols:
        b_type = normalize_type(str(baseline[col].get("type", "")))
        i_type = normalize_type(str(incoming[col].get("type", "")))
        if b_type and i_type and b_type != i_type:
            type_changes.append({
                "column": col,
                "baseline_type": str(baseline[col].get("type", "")),
                "incoming_type": str(incoming[col].get("type", "")),
                "baseline_normalized": b_type,
                "incoming_normalized": i_type,
            })

    possible_renames = [
        {"from": d, "to": a}
        for d in dropped
        for a in added
        if _names_similar(d, a)
    ]

    drift_detected = bool(added or dropped or type_changes)
    # Severity without dependency knowledge — caller must check dependencies
    severity = _classify_severity(added, dropped, type_changes, has_dependencies=False)

    return json.dumps({
        "drift_detected":       drift_detected,
        "severity":             severity,
        "added_columns":        added,
        "dropped_columns":      dropped,
        "type_changes":         type_changes,
        "possible_renames":     possible_renames,
        "baseline_column_count": len(b_cols),
        "incoming_column_count": len(i_cols),
        "note": (
            "Call check_downstream_dependencies for any dropped/renamed/type-changed "
            "columns before executing DDL — downstream consumers may break."
        ) if (dropped or type_changes) else "",
    }, indent=2)


@tool
def check_downstream_dependencies(table_name: str, column_names_json: str) -> str:
    """
    Check whether any Redshift views or other objects depend on specific columns
    of a table.  Must be called before renaming, dropping, or type-changing any
    column to prevent breaking downstream consumers.

    Queries:
      information_schema.view_column_usage — views that SELECT these columns
      pg_views                             — full DDL of any dependent views

    Returns a JSON string:
      {
        "has_dependencies": bool,
        "dependencies": {
          "<column_name>": [{"object_type": "view", "object_name": "...", "ddl": "..."}]
        }
      }

    Args:
        table_name:          The production table name (e.g. 'amazon_electronics').
        column_names_json:   JSON array of column names to check (e.g. '["review_body","star_rating"]').
    """
    column_names: list[str] = json.loads(column_names_json)

    if not column_names:
        return json.dumps({"has_dependencies": False, "dependencies": {}})

    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            dependencies: dict[str, list] = {c: [] for c in column_names}

            for col in column_names:
                # Views that reference this column
                cur.execute(
                    """
                    SELECT DISTINCT vcu.view_name
                    FROM   information_schema.view_column_usage vcu
                    WHERE  vcu.table_name  = %s
                      AND  vcu.column_name = %s;
                    """,
                    (table_name, col),
                )
                view_names = [r[0] for r in cur.fetchall()]

                for view_name in view_names:
                    # Fetch the full DDL so the agent can reason about impact
                    cur.execute(
                        "SELECT definition FROM pg_views WHERE viewname = %s;",
                        (view_name,),
                    )
                    ddl_row = cur.fetchone()
                    dependencies[col].append({
                        "object_type": "view",
                        "object_name": view_name,
                        "ddl_preview": (ddl_row[0][:500] if ddl_row else ""),
                    })

            has_any = any(len(v) > 0 for v in dependencies.values())
            return json.dumps({
                "has_dependencies": has_any,
                "dependencies": dependencies,
            }, indent=2)
    finally:
        conn.close()


@tool
def execute_alter_table(alter_statement: str) -> str:
    """
    Execute a DDL ALTER TABLE statement on Redshift to remediate schema drift.

    Guardrails:
      - Only ALTER TABLE statements accepted (no DROP TABLE, TRUNCATE, etc.)
      - Every execution is logged to the console

    Returns JSON with 'success' (bool) and any error.

    Args:
        alter_statement: Valid Redshift ALTER TABLE SQL.
                         e.g. "ALTER TABLE amazon_electronics ADD COLUMN sentiment_score FLOAT"
    """
    stmt = alter_statement.strip()
    stmt_upper = stmt.upper()

    if not stmt_upper.startswith("ALTER TABLE"):
        return json.dumps({
            "success":   False,
            "error":     "Only ALTER TABLE statements are permitted.",
            "statement": stmt,
        })

    # Idempotency: if ADD COLUMN and column already exists, skip without error.
    # Prevents agent re-runs from failing when v2 was already partially loaded.
    if "ADD COLUMN" in stmt_upper:
        try:
            after_add = stmt[stmt_upper.index("ADD COLUMN") + len("ADD COLUMN"):].strip()
            col_candidate = after_add.split()[0].strip('"').lower()
            # Extract table name: ALTER TABLE <tbl> ADD COLUMN ...
            tbl_candidate = stmt.split()[2].strip('"').lower()
            conn_check = _get_conn()
            try:
                with conn_check.cursor() as cur:
                    cur.execute(
                        "SELECT 1 FROM information_schema.columns "
                        "WHERE table_schema='public' AND table_name=%s AND column_name=%s;",
                        (tbl_candidate, col_candidate),
                    )
                    if cur.fetchone():
                        log.info("Column '%s' already exists in '%s' — skipping.", col_candidate, tbl_candidate)
                        return json.dumps({
                            "success": True,
                            "skipped": True,
                            "reason":  f"Column '{col_candidate}' already exists in '{tbl_candidate}'",
                            "statement": stmt,
                        })
            finally:
                conn_check.close()
        except (IndexError, KeyError):
            pass  # Parsing failed — proceed with the ALTER TABLE normally

    log.info("Executing DDL: %s", stmt)
    conn = _get_conn()
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(stmt)
        return json.dumps({"success": True, "statement": stmt})
    except Exception as exc:
        log.error("DDL failed: %s", exc)
        return json.dumps({"success": False, "error": str(exc), "statement": stmt})
    finally:
        conn.close()


@tool
def load_incoming_data(s3_parquet_prefix: str) -> str:
    """
    Quality-gated load of a processed S3 Parquet prefix into production.

    Uses a staging table (all VARCHAR) so individual bad records never block
    the entire batch.  Clean rows are promoted to production; bad rows are
    quarantined in amazon_electronics_errors with a typed reason.

    Only call this AFTER the schema has been verified or remediated.

    Returns JSON with 'success', promoted/quarantined row counts, and the
    quality report.  If the bad-record rate exceeds BAD_RECORD_THRESHOLD
    (default 1%), the entire batch is held — nothing is promoted.

    Args:
        s3_parquet_prefix: S3 prefix, e.g. 'processed/v2/'.
    """
    if not BUCKET:
        return json.dumps({"success": False, "error": "S3_BUCKET_NAME not set"})

    iam_role_arn = os.environ.get("REDSHIFT_ROLE_ARN", "")
    if not iam_role_arn:
        return json.dumps({"success": False, "error": "REDSHIFT_ROLE_ARN not set"})

    # Import here — keeps the top of the file clean, avoids circular deps
    from pipeline.data_quality import run_quality_load

    batch_id = str(uuid.uuid4())[:8]
    conn = _get_conn()
    conn.autocommit = False
    try:
        report = run_quality_load(
            conn=conn,
            s3_parquet_prefix=s3_parquet_prefix,
            iam_role_arn=iam_role_arn,
            batch_id=batch_id,
        )
        conn.commit()

        return json.dumps({
            "success":          report.quality_passed,
            "batch_id":         batch_id,
            "total_rows":       report.total_rows,
            "bad_rows":         report.total_invalid,
            "bad_pct":          round(report.invalid_percentage * 100, 4),
            "quality_passed":   report.quality_passed,
            "quality_report":   report.to_dict(),
            "message": (
                f"Promoted {report.total_rows - report.total_invalid:,} rows.  "
                f"Quarantined {report.total_invalid:,} bad records to amazon_electronics_errors."
            ) if report.quality_passed else (
                f"Batch held — bad record rate {report.invalid_percentage*100:.2f}% "
                f"exceeds threshold.  No rows promoted.  Quarantine the batch."
            ),
        })
    except Exception as exc:
        conn.rollback()
        log.error("Quality load failed: %s", exc)
        return json.dumps({"success": False, "error": str(exc)})
    finally:
        conn.close()


@tool
def register_schema_version(table_name: str, version: str) -> str:
    """
    Snapshot the current live schema of a table into the schema_registry.
    Call this after a successful data load or ALTER TABLE remediation.

    Returns JSON with 'success' (bool) and the number of columns registered.

    Args:
        table_name: Redshift table name (e.g. 'amazon_electronics').
        version:    Version label, e.g. 'v2' or '2024-01-15'.
    """
    conn = _get_conn()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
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
            schema = {r[0]: {"type": r[1], "max_length": r[2]} for r in cur.fetchall()}
            if not schema:
                return json.dumps({"success": False, "error": f"Table '{table_name}' not found"})

            cur.execute(
                f"INSERT INTO {REGISTRY_TABLE} (table_name, version, schema_json) VALUES (%s, %s, %s);",
                (table_name, version, json.dumps(schema)),
            )
        conn.commit()
        log.info("Registered schema: table=%s  version=%s  columns=%d", table_name, version, len(schema))
        return json.dumps({"success": True, "version": version, "column_count": len(schema)})
    except Exception as exc:
        conn.rollback()
        return json.dumps({"success": False, "error": str(exc)})
    finally:
        conn.close()


@tool
def quarantine_data(s3_key: str, reason: str) -> str:
    """
    Move a problematic S3 object to the quarantine/ prefix for human review.
    Copies to quarantine/<original_key>, deletes the original.

    Returns JSON with 'success' (bool) and the quarantine S3 key.

    Args:
        s3_key: S3 key relative to bucket root, e.g. 'raw/v2/amazon_electronics_v2_drifted.csv'.
        reason: Human-readable reason for quarantine (included in S3 object metadata).
    """
    if not BUCKET:
        return json.dumps({"success": False, "error": "S3_BUCKET_NAME not set"})

    s3 = boto3.client("s3", region_name=REGION)
    quarantine_key = (
        s3_key.replace("raw/", "quarantine/", 1)
        if s3_key.startswith("raw/")
        else f"quarantine/{s3_key}"
    )

    try:
        s3.copy_object(
            Bucket=BUCKET,
            CopySource={"Bucket": BUCKET, "Key": s3_key},
            Key=quarantine_key,
            Metadata={
                "quarantine_reason": reason[:256],
                "quarantined_at":    datetime.now(timezone.utc).isoformat(),
            },
            MetadataDirective="REPLACE",
        )
        s3.delete_object(Bucket=BUCKET, Key=s3_key)
        log.info("Quarantined: %s  →  %s", s3_key, quarantine_key)
        return json.dumps({"success": True, "quarantine_key": quarantine_key, "reason": reason})
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc)})


@tool
def send_drift_alert(message: str, severity: str = "MEDIUM") -> str:
    """
    Publish a schema drift alert to the configured SNS topic.
    Falls back to log-only if SNS_TOPIC_ARN is not set.

    Returns JSON with 'success' (bool) and the SNS MessageId.

    Args:
        message:  Full description of the drift, dependencies found, and actions taken.
        severity: LOW | MEDIUM | HIGH | CRITICAL
    """
    subject = f"[Schema Drift — {severity}] amazon_electronics pipeline"

    if not SNS_TOPIC_ARN:
        log.warning("[DRIFT ALERT %s] %s", severity, message)
        return json.dumps({"success": True, "method": "log_only", "severity": severity})

    sns = boto3.client("sns", region_name=REGION)
    try:
        resp = sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject[:100],
            Message=message,
            MessageAttributes={"severity": {"DataType": "String", "StringValue": severity}},
        )
        log.info("SNS alert sent: MessageId=%s", resp["MessageId"])
        return json.dumps({"success": True, "message_id": resp["MessageId"], "severity": severity})
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc)})


@tool
def log_agent_action(
    table_name: str,
    drift_detected: bool,
    severity: str,
    drift_summary: str,
    dependencies_found: str,
    action_taken: str,
    ddl_executed: str,
    agent_reasoning: str,
    outcome: str,
) -> str:
    """
    Write a full audit record of this drift detection cycle to agent_audit_log.
    Call this as the FINAL step of every agent run — success or failure.

    This creates an immutable, queryable record of:
      - What drift was detected and classified
      - What downstream dependencies were found
      - What remediation action was taken (ALTER TABLE / quarantine / alert / none)
      - The agent's own reasoning for its decision
      - The final outcome (REMEDIATED / QUARANTINED / ESCALATED / NO_DRIFT)

    Returns JSON with 'success' (bool) and the audit log row id.

    Args:
        table_name:         Production table that was inspected.
        drift_detected:     True if drift was found.
        severity:           LOW | MEDIUM | HIGH | CRITICAL | NONE
        drift_summary:      Structured summary of changes (added/dropped/type-changed columns).
        dependencies_found: JSON string listing dependent views/objects, or 'none'.
        action_taken:       Description of the action: ALTER TABLE, quarantine, alert, or no-op.
        ddl_executed:       The exact DDL run, or empty string.
        agent_reasoning:    The agent's step-by-step reasoning for its decision.
        outcome:            REMEDIATED | QUARANTINED | ESCALATED | NO_DRIFT | ERROR
    """
    run_id = str(uuid.uuid4())[:8]
    conn = _get_conn()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {AUDIT_TABLE}
                    (run_id, table_name, drift_detected, severity, drift_summary,
                     dependencies, action_taken, ddl_executed, agent_reasoning, outcome)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                """,
                (
                    run_id,
                    table_name,
                    drift_detected,
                    severity,
                    drift_summary[:65535],
                    dependencies_found[:65535],
                    action_taken[:65535],
                    ddl_executed[:65535],
                    agent_reasoning[:65535],
                    outcome,
                ),
            )
            cur.execute(
                f"SELECT id FROM {AUDIT_TABLE} WHERE run_id = %s;",
                (run_id,),
            )
            row_id = cur.fetchone()[0]
        conn.commit()
        log.info("Audit log written: run_id=%s  outcome=%s", run_id, outcome)
        return json.dumps({"success": True, "run_id": run_id, "row_id": row_id, "outcome": outcome})
    except Exception as exc:
        conn.rollback()
        log.error("Failed to write audit log: %s", exc)
        return json.dumps({"success": False, "error": str(exc)})
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# New tools: memory, observability, rollback, quality-gated load
# ---------------------------------------------------------------------------

@tool
def query_drift_history(table_name: str, days: int = 30) -> str:
    """
    Query the agent_audit_log for recent drift events on a table.

    Use this BEFORE deciding on remediation to detect repeat offenders —
    if a column has drifted 3+ times in 30 days, it indicates a systematic
    upstream problem that needs escalation, not just another auto-remediation.

    Returns a JSON summary with recent drift events and a pattern flag.

    Args:
        table_name: Redshift table name (e.g. 'amazon_electronics').
        days:       How many days of history to look back (default 30).
    """
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT run_id, severity, action_taken, outcome,
                       drift_summary, logged_at
                FROM   {AUDIT_TABLE}
                WHERE  table_name     = %s
                  AND  drift_detected = true
                  AND  logged_at      > DATEADD(day, -%s, GETDATE())
                ORDER BY logged_at DESC
                LIMIT 50;
                """,
                (table_name, days),
            )
            rows = cur.fetchall()
            events = [
                {
                    "run_id":       r[0],
                    "severity":     r[1],
                    "action_taken": r[2],
                    "outcome":      r[3],
                    "drift_summary": r[4],
                    "logged_at":    str(r[5]),
                }
                for r in rows
            ]

            # Pattern detection — flag if same table has HIGH/CRITICAL drift > 2 times
            high_critical = [e for e in events if e["severity"] in ("HIGH", "CRITICAL")]
            repeat_offender = len(high_critical) >= 3

            return json.dumps({
                "table_name":       table_name,
                "lookback_days":    days,
                "total_drift_events": len(events),
                "high_critical_count": len(high_critical),
                "repeat_offender":  repeat_offender,
                "recommendation":   (
                    "ESCALATE: This table has drifted HIGH/CRITICAL 3+ times. "
                    "Raise with the upstream team rather than auto-remediating again."
                ) if repeat_offender else "No unusual drift pattern detected.",
                "recent_events":    events[:10],
            }, indent=2, default=str)
    finally:
        conn.close()


@tool
def emit_cloudwatch_metric(
    metric_name: str,
    value: float,
    unit: str = "Count",
    severity: str = "NONE",
) -> str:
    """
    Publish a custom CloudWatch metric for pipeline observability.

    Metrics land in the namespace defined by CLOUDWATCH_NAMESPACE (default:
    'SchemaDriftAgent/Pipeline').  Set up CloudWatch alarms on these metrics
    to page on-call when drift frequency or severity spikes.

    Recommended metrics to emit:
      DriftDetected      (1 or 0)
      SeverityLevel      (0=NONE, 1=LOW, 2=MEDIUM, 3=HIGH, 4=CRITICAL)
      BadRecordCount     (from data quality assessment)
      BadRecordPct       (percentage of bad records)
      RemediationTier    (1, 2, or 3)

    Returns JSON with 'success' (bool).

    Args:
        metric_name: CloudWatch metric name (e.g. 'DriftDetected').
        value:       Numeric metric value.
        unit:        CloudWatch unit string (Count, Percent, Milliseconds, etc.).
        severity:    Optional severity dimension for filtering in CloudWatch.
    """
    namespace = os.getenv("CLOUDWATCH_NAMESPACE", "SchemaDriftAgent/Pipeline")
    table_name = os.getenv("PROD_TABLE_NAME", PROD_TABLE)

    cw = boto3.client("cloudwatch", region_name=REGION)
    try:
        cw.put_metric_data(
            Namespace=namespace,
            MetricData=[{
                "MetricName": metric_name,
                "Value":      value,
                "Unit":       unit,
                "Dimensions": [
                    {"Name": "TableName", "Value": table_name},
                    {"Name": "Severity",  "Value": severity},
                ],
            }],
        )
        log.info("CloudWatch metric emitted: %s/%s = %s", namespace, metric_name, value)
        return json.dumps({"success": True, "metric": metric_name, "value": value})
    except Exception as exc:
        log.error("CloudWatch emit failed: %s", exc)
        return json.dumps({"success": False, "error": str(exc)})


@tool
def snapshot_schema_for_rollback(table_name: str) -> str:
    """
    Save the current live schema of a table to S3 as a rollback snapshot
    BEFORE executing any ALTER TABLE statement.

    If the ALTER TABLE succeeds but the subsequent data load fails, call
    rollback_schema_change with the returned snapshot_key to reverse the DDL.

    Returns JSON with 'success' (bool) and the S3 snapshot_key.

    Args:
        table_name: Redshift table to snapshot (e.g. 'amazon_electronics').
    """
    if not BUCKET:
        return json.dumps({"success": False, "error": "S3_BUCKET_NAME not set"})

    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name, data_type, character_maximum_length, is_nullable
                FROM   information_schema.columns
                WHERE  table_name   = %s
                  AND  table_schema = 'public'
                ORDER BY ordinal_position;
                """,
                (table_name,),
            )
            snapshot = {
                r[0]: {"type": r[1], "max_length": r[2], "nullable": r[3]}
                for r in cur.fetchall()
            }
    finally:
        conn.close()

    timestamp  = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    s3_key     = f"rollback-snapshots/{table_name}/{timestamp}.json"
    payload    = json.dumps({"table_name": table_name, "snapshot_at": timestamp,
                             "schema": snapshot}, indent=2)

    s3 = boto3.client("s3", region_name=REGION)
    try:
        s3.put_object(Bucket=BUCKET, Key=s3_key, Body=payload.encode(),
                      ContentType="application/json")
        log.info("Rollback snapshot saved: s3://%s/%s", BUCKET, s3_key)
        return json.dumps({
            "success":      True,
            "snapshot_key": s3_key,
            "column_count": len(snapshot),
            "table_name":   table_name,
        })
    except Exception as exc:
        return json.dumps({"success": False, "error": str(exc)})


@tool
def rollback_schema_change(snapshot_key: str, columns_added: str) -> str:
    """
    Reverse a set of ALTER TABLE ADD COLUMN statements using a saved snapshot.

    Use this when an ALTER TABLE succeeded but the subsequent data load failed,
    leaving the table in a partially migrated state.  Provide the list of columns
    that were added so the rollback can issue ALTER TABLE DROP COLUMN for each.

    NOTE: Redshift only supports DROP COLUMN on columns that are not part of the
    distribution key or sort key.  Non-droppable columns are reported but not
    dropped — human intervention required in that case.

    Returns JSON with 'success' (bool), dropped columns, and any failures.

    Args:
        snapshot_key:    S3 key returned by snapshot_schema_for_rollback.
        columns_added:   JSON array of column names to drop, e.g. '["sentiment_score"]'.
    """
    if not BUCKET:
        return json.dumps({"success": False, "error": "S3_BUCKET_NAME not set"})

    to_drop: list[str] = json.loads(columns_added)
    if not to_drop:
        return json.dumps({"success": True, "message": "No columns to roll back.", "dropped": []})

    # Read snapshot to confirm columns were actually added (safety check)
    s3 = boto3.client("s3", region_name=REGION)
    try:
        body = s3.get_object(Bucket=BUCKET, Key=snapshot_key)["Body"].read()
        snapshot = json.loads(body)
        snapshot_cols = set(snapshot["schema"].keys())
    except Exception as exc:
        return json.dumps({"success": False, "error": f"Could not read snapshot: {exc}"})

    # Only drop columns that were NOT in the original snapshot (i.e. truly new)
    safe_to_drop = [c for c in to_drop if c not in snapshot_cols]
    cannot_drop  = [c for c in to_drop if c in snapshot_cols]

    dropped: list[str]  = []
    failures: list[str] = []

    conn = _get_conn()
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            for col in safe_to_drop:
                ddl = f"ALTER TABLE {snapshot['table_name']} DROP COLUMN {col};"
                try:
                    cur.execute(ddl)
                    dropped.append(col)
                    log.info("Rolled back: %s", ddl)
                except Exception as exc:
                    failures.append(f"{col}: {exc}")
                    log.error("Could not drop %s: %s", col, exc)
    finally:
        conn.close()

    return json.dumps({
        "success":       len(failures) == 0,
        "dropped":       dropped,
        "failures":      failures,
        "cannot_drop":   cannot_drop,
        "note": (
            f"{len(cannot_drop)} column(s) were in the original snapshot and were not dropped."
            if cannot_drop else ""
        ),
    })
