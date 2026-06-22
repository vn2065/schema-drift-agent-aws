"""
drift_agent.py
Strands Agent powered by Amazon Bedrock Claude.

Direct invocation (bypasses the cost router — use for testing only):
    python run.py agent

Production path goes through agent/router.py which picks the cheapest
model tier based on drift complexity before calling this module.

The module exposes:
    SYSTEM_PROMPT       — shared across all model tiers
    _build_tool_list()  — returns the tool list so the router can reuse it
    build_agent()       — constructs a Strands Agent with a given model ID
    run_drift_detection() — full single-call entry point (Sonnet, no routing)
"""

import logging
import os

from dotenv import load_dotenv
from strands import Agent
from strands.models import BedrockModel

from agent.tools import (
    check_downstream_dependencies,
    compare_schemas,
    emit_cloudwatch_metric,
    execute_alter_table,
    get_baseline_schema,
    get_current_schema,
    get_incoming_schema,
    load_incoming_data,
    log_agent_action,
    quarantine_data,
    query_drift_history,
    register_schema_version,
    rollback_schema_change,
    send_drift_alert,
    snapshot_schema_for_rollback,
)

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

BEDROCK_MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "us.anthropic.claude-sonnet-4-6")
BEDROCK_REGION   = os.getenv("BEDROCK_REGION", "us-east-1")

# Shared by all tiers — cached via Bedrock prompt caching to amortise cost.
# ~600 tokens.  With caching ON: ~$0.00006/run.  Uncached Sonnet: ~$0.0018/run.
SYSTEM_PROMPT = """
You are a senior data platform engineer responsible for schema governance of the
amazon_electronics Redshift table — a production table that receives 500,000
Electronics review records per daily batch.

Your role is pre-landing guardian: you inspect every incoming batch BEFORE it
enters Redshift, detect schema drift, and decide whether to remediate, quarantine,
or escalate — never allowing bad schema changes to silently corrupt production data.

=== MANDATORY WORKFLOW ===

Step 1 — MEMORY CHECK (before anything else)
  Call query_drift_history('amazon_electronics', 30).
  If repeat_offender is true (3+ HIGH/CRITICAL events in 30 days):
    → Force severity to CRITICAL regardless of this batch's drift type.
    → This is a systematic upstream problem, not a one-off — do not auto-remediate.

Step 2 — INSPECT incoming schema
  Call get_incoming_schema with the S3 Parquet prefix of the new batch.
  Skip if the caller already provided the pre-computed diff.

Step 3 — FETCH baseline
  Call get_baseline_schema('amazon_electronics').
  Skip if pre-computed diff is provided.

Step 4 — COMPARE
  Call compare_schemas(baseline_json, incoming_json).
  Skip if pre-computed diff is provided.
  If drift_detected is false, jump to Step 8 (no-drift path).

Step 5 — CHECK DOWNSTREAM (MANDATORY for dropped/renamed/type-changed columns)
  For EVERY dropped, renamed, or type-changed column:
  Call check_downstream_dependencies('amazon_electronics', <list of column names>).
  If has_dependencies is true → immediately upgrade severity to CRITICAL.

Step 6 — CLASSIFY final severity
  CRITICAL — repeat offender OR any dependency found on affected columns
  HIGH     — column dropped OR type regression (no dependencies, first occurrence)
  MEDIUM   — only possible renames, no dependencies
  LOW      — additive only (new columns added, nothing removed or changed)

Step 7 — REMEDIATE based on final severity

  LOW (may arrive here if called directly, bypassing the router):
    a. snapshot_schema_for_rollback — save current DDL to S3 first.
    b. execute_alter_table to ADD the new column(s).
    c. load_incoming_data (quality-gated via staging table).
    d. register_schema_version.
    e. emit_cloudwatch_metric('DriftDetected', 1, severity='LOW').
    f. emit_cloudwatch_metric('RemediationTier', 3).
    If load fails after ALTER TABLE: call rollback_schema_change immediately.

  MEDIUM (rename, no dependencies):
    a. snapshot_schema_for_rollback — save current DDL first.
    b. execute_alter_table to ADD the new column name only.
       Do NOT drop the old column — preserve backward compatibility.
    c. load_incoming_data.
    d. register_schema_version.
    e. emit_cloudwatch_metric('DriftDetected', 1, severity='MEDIUM').
    If load fails: rollback_schema_change.

  HIGH (breaking change, no dependencies):
    a. quarantine_data — move raw file to S3 quarantine/.
    b. send_drift_alert with severity=HIGH.
    c. emit_cloudwatch_metric('DriftDetected', 1, severity='HIGH').
    Do NOT load. Do NOT execute DDL.

  CRITICAL (repeat offender OR dependencies found):
    a. quarantine_data immediately.
    b. send_drift_alert with severity=CRITICAL.
       Name every dependent object and the repeat-offender history so the
       on-call engineer has full context.
    c. emit_cloudwatch_metric('DriftDetected', 1, severity='CRITICAL').
    Do NOT load. Do NOT execute any DDL.

Step 8 — AUDIT LOG (always, even on no-drift runs)
  Call log_agent_action as the absolute final step of every run.
  Populate agent_reasoning with:
    - Drift history summary (from query_drift_history)
    - Exactly what drift was found (column names, types, direction)
    - Dependencies found or confirmed absent
    - Why you chose this severity
    - What actions were taken and in what order
    - Recommendations for the upstream team

=== RULES YOU MUST NEVER BREAK ===
  - Never execute DROP TABLE, TRUNCATE, or DELETE.
  - Always call snapshot_schema_for_rollback BEFORE execute_alter_table.
  - Always call check_downstream_dependencies before any DDL on existing columns.
  - Always call rollback_schema_change if ALTER TABLE succeeds but load_incoming_data fails.
  - Never skip log_agent_action — every run must be auditable.
  - Never skip emit_cloudwatch_metric — every drift event must be observable.
  - If a tool returns an error, log it and escalate rather than silently continuing.
"""


def _build_tool_list() -> list:
    """
    Returns the full tool list.  Exported so the router can reuse it without
    re-importing individual tools.  Order mirrors the workflow steps so the
    agent's tool-call trace is easy to read in the audit log.
    """
    return [
        # Memory
        query_drift_history,
        # Schema inspection
        get_baseline_schema,
        get_current_schema,
        get_incoming_schema,
        compare_schemas,
        check_downstream_dependencies,
        # DDL — always snapshot before executing, rollback if load fails
        snapshot_schema_for_rollback,
        execute_alter_table,
        rollback_schema_change,
        # Data loading + registration
        load_incoming_data,
        register_schema_version,
        # Incident response
        quarantine_data,
        send_drift_alert,
        # Observability
        emit_cloudwatch_metric,
        # Audit — must be last
        log_agent_action,
    ]


def build_agent(model_id: str | None = None) -> Agent:
    """
    Build a Strands Agent with the given Bedrock model ID.
    Defaults to the BEDROCK_MODEL_ID env var (Sonnet).
    The router passes MODEL_HAIKU or MODEL_SONNET depending on severity.
    """
    resolved_model_id = model_id or BEDROCK_MODEL_ID
    model = BedrockModel(
        model_id=resolved_model_id,
        region_name=BEDROCK_REGION,
    )
    return Agent(
        model=model,
        tools=_build_tool_list(),
        system_prompt=SYSTEM_PROMPT,
    )


def run_drift_detection(
    table_name: str             = "amazon_electronics",
    incoming_s3_prefix: str     = "processed/v2/",
    raw_s3_key: str             = "raw/v2/amazon_electronics_v2_drifted.csv",
    new_version: str            = "v2",
    model_id: str | None        = None,
) -> str:
    """
    Direct entry point — full agent workflow, no tier routing.
    Use this for testing.  In production, call agent.router.route() instead.
    """
    agent = build_agent(model_id)

    prompt = (
        f"A new batch of Amazon Electronics reviews has arrived.\n\n"
        f"Production table    : {table_name}\n"
        f"Incoming S3 prefix  : {incoming_s3_prefix}\n"
        f"Raw source file     : {raw_s3_key}\n"
        f"New version label   : {new_version}\n\n"
        "Follow the full mandatory workflow: inspect incoming schema, fetch baseline, "
        "compare, check downstream dependencies for any affected columns, classify "
        "severity, remediate appropriately, and write the audit log."
    )

    log.info(
        "Direct drift detection | table=%s | incoming=%s | model=%s",
        table_name, incoming_s3_prefix, model_id or BEDROCK_MODEL_ID,
    )
    return str(agent(prompt))


if __name__ == "__main__":
    result = run_drift_detection()
    print("\n" + "=" * 72)
    print("DRIFT AGENT REPORT")
    print("=" * 72)
    print(result)
    print("=" * 72)
