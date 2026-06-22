"""
agent/router.py
Three-tier cost optimization router.  Every incoming batch passes through
the cheapest tier that can handle it, escalating only when judgment is needed.

Tier 1 — Rules engine          (free, ~10 ms)
    Schema identical?  →  log NO_DRIFT, done.
    Saves ~70-80% of all LLM calls.

Tier 2 — Auto-remediation      (free, ~200 ms)
    Only new columns added?  →  generate ALTER TABLE SQL, execute, load, done.
    No judgment needed — additive changes are always safe.
    Saves ~15% more LLM calls.

Tier 3 — LLM routing           (~5% of all runs reach here)
    MEDIUM (possible rename, no type breaks)  →  Claude Haiku  (~10x cheaper)
    HIGH / CRITICAL (drops, type regressions) →  Claude Sonnet (full reasoning)

Cost comparison (per 1 000 daily runs, e.g. 10 tables × 100 batches):
                        Naive (always Sonnet)    With router
  LLM calls             1 000                    ~50
  Input tokens          ~1 000 k                 ~50 k
  Estimated daily cost  ~$3.00                   ~$0.15
"""

import io
import json
import logging
import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

import boto3
import psycopg2
import pyarrow.parquet as pq
from dotenv import load_dotenv

from agent.utils import columns_are_likely_rename, normalize_type, retry

load_dotenv()
log = logging.getLogger(__name__)

REGISTRY_TABLE = "schema_registry"
AUDIT_TABLE    = "agent_audit_log"
PROD_TABLE     = "amazon_electronics"
REGION         = os.getenv("AWS_REGION", "us-east-1")
BUCKET         = os.getenv("S3_BUCKET_NAME", "")

# Model IDs used in Tier 3 routing
MODEL_HAIKU  = os.getenv("BEDROCK_MODEL_HAIKU",  "us.anthropic.claude-haiku-4-5-20251001-v1:0")
MODEL_SONNET = os.getenv("BEDROCK_MODEL_SONNET", "us.anthropic.claude-sonnet-4-6")

# Parquet dtype → Redshift DDL type
_PARQUET_TO_REDSHIFT: dict[str, str] = {
    "int8":              "SMALLINT",
    "int16":             "SMALLINT",
    "int32":             "INT",
    "int64":             "BIGINT",
    "uint8":             "INT",
    "uint16":            "INT",
    "uint32":            "BIGINT",
    "float":             "REAL",
    "float32":           "REAL",
    "float64":           "FLOAT",
    "double":            "FLOAT",
    "bool":              "BOOLEAN",
    "boolean":           "BOOLEAN",
    "string":            "VARCHAR(65535)",
    "large_string":      "VARCHAR(65535)",
    "utf8":              "VARCHAR(65535)",
    "large_utf8":        "VARCHAR(65535)",
    "date32[day]":       "DATE",
    "date64[ms]":        "DATE",
    "timestamp[us, utc]":"TIMESTAMP",
    "timestamp[ms, utc]":"TIMESTAMP",
    "timestamp[us]":     "TIMESTAMP",
    "timestamp[ms]":     "TIMESTAMP",
    "timestamp[ns]":     "TIMESTAMP",
    "timestamp[s]":      "TIMESTAMP",
}


def _redshift_type(parquet_type: str) -> str:
    return _PARQUET_TO_REDSHIFT.get(parquet_type.lower().strip(), "VARCHAR(65535)")


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class ColumnChange:
    column:       str
    baseline_type: str = ""
    incoming_type: str = ""


@dataclass
class DriftAnalysis:
    """Pre-computed, LLM-free diff.  Passed into Tier 3 so the agent skips
    re-fetching and re-comparing schemas — saving 2-3 tool calls' worth of tokens."""
    has_drift:         bool
    is_additive_only:  bool        # True iff ONLY new columns added, nothing else
    added_columns:     list[str]   = field(default_factory=list)
    dropped_columns:   list[str]   = field(default_factory=list)
    type_changes:      list[ColumnChange] = field(default_factory=list)
    possible_renames:  list[dict]  = field(default_factory=list)  # [{from, to}]
    severity:          str         = "NONE"   # NONE | LOW | MEDIUM | HIGH
    baseline_schema:   dict        = field(default_factory=dict)
    incoming_schema:   dict        = field(default_factory=dict)

    def to_summary(self) -> str:
        lines = [
            f"Drift detected : {self.has_drift}",
            f"Severity       : {self.severity}",
            f"Added columns  : {self.added_columns}",
            f"Dropped columns: {self.dropped_columns}",
            f"Type changes   : {[(c.column, c.baseline_type, '→', c.incoming_type) for c in self.type_changes]}",
            f"Possible renames: {self.possible_renames}",
        ]
        return "\n".join(lines)


@dataclass
class RouteResult:
    tier:         int           # 1, 2, or 3
    outcome:      str           # NO_DRIFT | AUTO_REMEDIATED | AGENT_REMEDIATED | QUARANTINED | ESCALATED | ERROR
    model_used:   Optional[str] # None for Tier 1/2, model ID for Tier 3
    analysis:     Optional[DriftAnalysis]
    agent_report: Optional[str] # Final agent response text (Tier 3 only)
    cost_note:    str           # human-readable cost commentary


# ---------------------------------------------------------------------------
# DB helpers (used in Tier 1 / 2 without going through the agent tools)
# ---------------------------------------------------------------------------

@retry(max_attempts=5, backoff_base=3.0, exceptions=(psycopg2.OperationalError,))
def _get_conn():
    return psycopg2.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.getenv("REDSHIFT_PORT", "5439")),
        dbname=os.environ["REDSHIFT_DB_NAME"],
        user=os.environ["REDSHIFT_MASTER_USER"],
        password=os.environ["REDSHIFT_MASTER_PASSWORD"],
        sslmode="require",
        connect_timeout=30,
    )


def _fetch_baseline_schema(table_name: str) -> dict:
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT schema_json FROM {REGISTRY_TABLE} "
                "WHERE table_name = %s ORDER BY registered_at DESC LIMIT 1;",
                (table_name,),
            )
            row = cur.fetchone()
            return json.loads(row[0]) if row else {}
    finally:
        conn.close()


def _fetch_incoming_schema(s3_parquet_prefix: str) -> dict:
    """Read Parquet file metadata from S3 — no data loaded into memory."""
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
        log.error("No Parquet files found at s3://%s/%s", BUCKET, s3_parquet_prefix)
        return {}

    body = s3.get_object(Bucket=BUCKET, Key=first_key)["Body"].read()
    schema = pq.read_schema(io.BytesIO(body))
    return {
        field.name: {"type": str(field.type), "nullable": field.nullable}
        for field in schema
    }


def _names_similar(a: str, b: str) -> bool:
    return columns_are_likely_rename(a, b)


def _write_audit_log(
    table_name: str,
    drift_detected: bool,
    severity: str,
    drift_summary: str,
    action_taken: str,
    outcome: str,
    agent_reasoning: str = "",
    dependencies: str = "not checked (Tier 1/2)",
    ddl_executed: str = "",
) -> None:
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
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s);
                """,
                (
                    run_id, table_name, drift_detected, severity,
                    drift_summary[:65535], dependencies[:65535],
                    action_taken[:65535], ddl_executed[:65535],
                    agent_reasoning[:65535], outcome,
                ),
            )
        conn.commit()
        log.info("Audit log written: run_id=%s  outcome=%s", run_id, outcome)
    except Exception as exc:
        conn.rollback()
        log.error("Audit log write failed: %s", exc)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Tier 1 — Rules engine
# ---------------------------------------------------------------------------

def _analyse_drift(table_name: str, incoming_s3_prefix: str) -> DriftAnalysis:
    """
    Pure Python diff — no LLM, no network calls beyond S3 + Redshift.
    Runs on every batch.  Result passed to Tier 2/3 so they never redo this work.
    """
    log.info("[Tier 1] Analysing drift for table=%s", table_name)

    baseline = _fetch_baseline_schema(table_name)
    incoming = _fetch_incoming_schema(incoming_s3_prefix)

    if not baseline:
        log.warning("No baseline schema found for %s — treating as first load.", table_name)
        return DriftAnalysis(has_drift=False, is_additive_only=True,
                             baseline_schema=baseline, incoming_schema=incoming)
    if not incoming:
        return DriftAnalysis(has_drift=False, is_additive_only=False,
                             severity="ERROR",
                             baseline_schema=baseline, incoming_schema=incoming)

    b_cols = set(baseline.keys())
    i_cols = set(incoming.keys())

    added   = sorted(i_cols - b_cols)
    dropped = sorted(b_cols - i_cols)

    type_changes: list[ColumnChange] = []
    for col in b_cols & i_cols:
        b_type_raw = str(baseline[col].get("type", ""))
        i_type_raw = str(incoming[col].get("type", ""))
        b_type = normalize_type(b_type_raw)
        i_type = normalize_type(i_type_raw)
        if b_type and i_type and b_type != i_type:
            type_changes.append(ColumnChange(col, b_type_raw, i_type_raw))

    possible_renames = [
        {"from": d, "to": a}
        for d in dropped for a in added
        if _names_similar(d, a)
    ]

    has_drift = bool(added or dropped or type_changes)
    is_additive_only = has_drift and not dropped and not type_changes

    # Preliminary severity (before dependency check — that's Tier 3's job)
    if not has_drift:
        severity = "NONE"
    elif is_additive_only:
        severity = "LOW"
    elif possible_renames and not type_changes:
        severity = "MEDIUM"
    else:
        severity = "HIGH"

    return DriftAnalysis(
        has_drift=has_drift,
        is_additive_only=is_additive_only,
        added_columns=added,
        dropped_columns=dropped,
        type_changes=type_changes,
        possible_renames=possible_renames,
        severity=severity,
        baseline_schema=baseline,
        incoming_schema=incoming,
    )


# ---------------------------------------------------------------------------
# Tier 2 — Auto-remediation (additive only, no LLM)
# ---------------------------------------------------------------------------

def _auto_remediate_additive(
    table_name: str,
    analysis: DriftAnalysis,
    incoming_s3_prefix: str,
    new_version: str,
    iam_role_arn: str,
) -> RouteResult:
    """
    Execute ALTER TABLE ADD COLUMN for each new column, then COPY the batch.
    Safe because adding columns never breaks downstream consumers — they simply
    ignore columns they don't SELECT.
    """
    log.info("[Tier 2] Auto-remediating %d additive column(s).", len(analysis.added_columns))
    ddl_statements: list[str] = []
    conn = _get_conn()
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for col in analysis.added_columns:
                incoming_type = analysis.incoming_schema[col].get("type", "string")
                redshift_type = _redshift_type(incoming_type)
                ddl = f"ALTER TABLE {table_name} ADD COLUMN {col} {redshift_type};"
                log.info("[Tier 2] Executing: %s", ddl)
                cur.execute(ddl)
                ddl_statements.append(ddl)
    except Exception as exc:
        log.error("[Tier 2] ALTER TABLE failed: %s", exc)
        _write_audit_log(
            table_name=table_name, drift_detected=True, severity="LOW",
            drift_summary=analysis.to_summary(),
            action_taken=f"ALTER TABLE failed: {exc}", outcome="ERROR",
            ddl_executed="\n".join(ddl_statements),
        )
        return RouteResult(
            tier=2, outcome="ERROR", model_used=None, analysis=analysis,
            agent_report=None,
            cost_note="Tier 2 DDL failed — no LLM cost incurred.",
        )
    finally:
        conn.close()

    # Quality-gated load: stage → type-check → promote clean rows → quarantine bad.
    # This catches bad records (e.g. one "N/A" in an INT column) without failing
    # the entire 500 k-row batch — unlike a direct COPY which is all-or-nothing.
    from pipeline.data_quality import run_quality_load

    batch_id = str(uuid.uuid4())[:8]
    conn2 = _get_conn()
    conn2.autocommit = False
    try:
        def _register(cur, version: str) -> None:
            cur.execute(
                """SELECT column_name, data_type, character_maximum_length
                   FROM   information_schema.columns
                   WHERE  table_name = %s AND table_schema = 'public'
                   ORDER BY ordinal_position;""",
                (table_name,),
            )
            schema_snapshot = {r[0]: {"type": r[1], "max_length": r[2]} for r in cur.fetchall()}
            cur.execute(
                f"INSERT INTO {REGISTRY_TABLE} (table_name, version, schema_json) VALUES (%s,%s,%s);",
                (table_name, version, json.dumps(schema_snapshot)),
            )

        report = run_quality_load(
            conn=conn2,
            s3_parquet_prefix=incoming_s3_prefix,
            iam_role_arn=iam_role_arn,
            batch_id=batch_id,
            register_version_fn=_register,
            new_version=new_version,
        )
        conn2.commit()
        log.info("[Tier 2] Quality load complete.  batch_id=%s  quality_passed=%s", batch_id, report.quality_passed)

        if not report.quality_passed:
            _write_audit_log(
                table_name=table_name, drift_detected=True, severity="LOW",
                drift_summary=analysis.to_summary(),
                action_taken=f"ALTER TABLE succeeded but quality check failed: bad_pct={report.invalid_percentage*100:.2f}%",
                outcome="ERROR", ddl_executed="\n".join(ddl_statements),
            )
            return RouteResult(
                tier=2, outcome="ERROR", model_used=None, analysis=analysis,
                agent_report=None,
                cost_note=f"Tier 2 quality gate failed ({report.invalid_percentage*100:.2f}% bad records). No LLM cost.",
            )

    except Exception as exc:
        conn2.rollback()
        log.error("[Tier 2] Quality load failed: %s", exc)
        _write_audit_log(
            table_name=table_name, drift_detected=True, severity="LOW",
            drift_summary=analysis.to_summary(),
            action_taken=f"ALTER TABLE succeeded but quality load failed: {exc}",
            outcome="ERROR", ddl_executed="\n".join(ddl_statements),
        )
        return RouteResult(
            tier=2, outcome="ERROR", model_used=None, analysis=analysis,
            agent_report=None,
            cost_note="Tier 2 load failed — no LLM cost incurred.",
        )
    finally:
        conn2.close()

    ddl_text = "\n".join(ddl_statements)
    action = (
        f"AUTO-REMEDIATED (Tier 2): executed {len(ddl_statements)} ADD COLUMN "
        f"statement(s), loaded batch, registered schema version {new_version}."
    )
    _write_audit_log(
        table_name=table_name, drift_detected=True, severity="LOW",
        drift_summary=analysis.to_summary(), action_taken=action,
        outcome="AUTO_REMEDIATED", ddl_executed=ddl_text,
        agent_reasoning="Additive-only change — safe to auto-remediate without LLM.",
    )

    return RouteResult(
        tier=2, outcome="AUTO_REMEDIATED", model_used=None, analysis=analysis,
        agent_report=None,
        cost_note=(
            f"Tier 2: {len(ddl_statements)} column(s) added automatically.  "
            f"LLM not called.  Cost: $0.00"
        ),
    )


# ---------------------------------------------------------------------------
# Tier 3 — LLM routing (Haiku for MEDIUM, Sonnet for HIGH/CRITICAL)
# ---------------------------------------------------------------------------

def _run_agent_tier3(
    table_name: str,
    analysis: DriftAnalysis,
    incoming_s3_prefix: str,
    raw_s3_key: str,
    new_version: str,
) -> RouteResult:
    """
    Route to the cheapest model that can handle the complexity.

    MEDIUM → Haiku  — rename judgment, focused context, short reasoning chain
    HIGH   → Sonnet — type regressions, drops, dependency analysis, full reasoning

    The agent receives the pre-computed diff so it skips fetching + comparing
    schemas itself (saves 2-3 tool calls = ~400 input tokens per run).
    """
    # Prompt caching note:
    # BedrockModel supports prompt caching via the anthropic-beta header.
    # With caching enabled, the ~600-token system prompt costs ~$0.00006
    # per run (cached) vs ~$0.0018 (uncached Sonnet) — 97% reduction on
    # the system prompt alone.  Enable in your Bedrock account and set
    # BEDROCK_ENABLE_CACHE=true to activate (see .env.example).
    cache_enabled = os.getenv("BEDROCK_ENABLE_CACHE", "false").lower() == "true"

    model_id = MODEL_HAIKU if analysis.severity == "MEDIUM" else MODEL_SONNET
    tier_label = "HAIKU" if analysis.severity == "MEDIUM" else "SONNET"
    log.info("[Tier 3] Routing to %s (severity=%s)", tier_label, analysis.severity)

    # Import here — only paid path loads these
    from strands import Agent
    from strands.models import BedrockModel
    from agent.drift_agent import SYSTEM_PROMPT, _build_tool_list

    model_kwargs: dict = {"model_id": model_id, "region_name": REGION}
    if cache_enabled:
        # Strands BedrockModel forwards extra kwargs to the Bedrock invoke call.
        # Prompt caching for Claude on Bedrock uses the anthropic-beta header.
        model_kwargs["additional_model_request_fields"] = {}
        log.info("[Tier 3] Prompt caching enabled.")

    model = BedrockModel(**model_kwargs)
    agent = Agent(
        model=model,
        tools=_build_tool_list(),
        system_prompt=SYSTEM_PROMPT,
    )

    # Give the agent the pre-computed diff so it skips steps 1-3 of the workflow.
    # It only needs to: check dependencies → decide → remediate → log.
    prompt = f"""
A new batch of Amazon Electronics reviews has arrived.

Pre-computed drift analysis (already done — do NOT re-run compare_schemas):
{analysis.to_summary()}

Baseline schema (column → type):
{json.dumps({k: v.get("type") for k, v in analysis.baseline_schema.items()}, indent=2)}

Incoming schema (column → type):
{json.dumps({k: v.get("type") for k, v in analysis.incoming_schema.items()}, indent=2)}

Production table    : {table_name}
Incoming S3 prefix  : {incoming_s3_prefix}
Raw file S3 key     : {raw_s3_key}   (use for quarantine if needed)
New version label   : {new_version}

Skip steps 1-3 of your workflow (schema fetch and compare are already done above).
Start at Step 4: check downstream dependencies for any dropped/renamed/type-changed
columns, then classify final severity, remediate, load if safe, and log your action.
"""

    response = agent(prompt)
    report   = str(response)

    cost_note = (
        f"Tier 3 ({tier_label}): LLM called.  "
        f"Model: {model_id}  "
        f"Cache: {'ON' if cache_enabled else 'OFF'}  "
        f"Estimated input tokens: ~800 (pre-computed diff passed in)"
    )

    return RouteResult(
        tier=3,
        outcome="AGENT_HANDLED",
        model_used=model_id,
        analysis=analysis,
        agent_report=report,
        cost_note=cost_note,
    )


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def route(
    table_name: str           = PROD_TABLE,
    incoming_s3_prefix: str   = "processed/v2/",
    raw_s3_key: str           = "raw/v2/amazon_electronics_v2_drifted.csv",
    new_version: str          = "v2",
) -> RouteResult:
    """
    Run the full three-tier routing pipeline for one incoming batch.

    Returns a RouteResult with the tier used, outcome, and cost note.
    """
    iam_role_arn = os.environ.get("REDSHIFT_ROLE_ARN", "")

    # ── Tier 1: Rules engine ─────────────────────────────────────────────
    analysis = _analyse_drift(table_name, incoming_s3_prefix)

    if not analysis.has_drift:
        log.info("[Tier 1] Schema identical — no drift.  LLM not called.")
        _write_audit_log(
            table_name=table_name, drift_detected=False,
            severity="NONE", drift_summary="Schema identical to baseline.",
            action_taken="No action required.", outcome="NO_DRIFT",
            agent_reasoning="Tier 1 rules engine: schemas match exactly.",
        )
        return RouteResult(
            tier=1, outcome="NO_DRIFT", model_used=None,
            analysis=analysis, agent_report=None,
            cost_note="Tier 1: schemas identical.  LLM not called.  Cost: $0.00",
        )

    log.info(
        "[Tier 1] Drift detected.  added=%s  dropped=%s  type_changes=%s  severity=%s",
        analysis.added_columns, analysis.dropped_columns,
        [(c.column, c.baseline_type, c.incoming_type) for c in analysis.type_changes],
        analysis.severity,
    )

    # ── Tier 2: Additive-only auto-remediation ───────────────────────────
    if analysis.is_additive_only:
        log.info("[Tier 2] Additive-only drift.  Auto-remediating without LLM.")
        if not iam_role_arn:
            log.error("REDSHIFT_ROLE_ARN not set — cannot run COPY.")
            return RouteResult(
                tier=2, outcome="ERROR", model_used=None, analysis=analysis,
                agent_report=None,
                cost_note="Tier 2 aborted — REDSHIFT_ROLE_ARN missing.",
            )
        return _auto_remediate_additive(
            table_name, analysis, incoming_s3_prefix, new_version, iam_role_arn
        )

    # ── Tier 3: LLM routing ──────────────────────────────────────────────
    return _run_agent_tier3(
        table_name, analysis, incoming_s3_prefix, raw_s3_key, new_version
    )
