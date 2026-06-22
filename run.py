"""
run.py — Single entry point for the schema-drift-agent-aws pipeline.

Usage
─────
  python run.py <command>

Commands
────────
  setup      Provision all AWS resources (S3, IAM, Redshift, Glue, SNS)
  download   Stream dataset from HuggingFace and write baseline + drifted CSVs
  upload     Upload CSVs to S3 raw/ prefix
  glue       Trigger the Glue ETL job on AWS (submits and polls until done)
  load       COPY processed Parquet files into Redshift + register schema
  agent      Run the Strands/Bedrock drift detection agent
  teardown   Delete ALL schema-drift-demo-* AWS resources
  pipeline   Run download → upload → glue → load in sequence
  all        Run the full pipeline and then the drift agent
"""

import argparse
import io
import logging
import os
import sys

# Ensure UTF-8 output on Windows consoles (cp1252 cannot encode arrows/emoji)
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Command handlers
# ---------------------------------------------------------------------------

def cmd_setup() -> None:
    from infra.setup_aws import main
    main()


def cmd_teardown() -> None:
    from infra.teardown_aws import main
    main()


def cmd_download() -> None:
    from data.download_dataset import main
    main()


def cmd_upload() -> None:
    from pipeline.upload_to_s3 import main
    main()


def cmd_glue() -> None:
    """Submit both Glue job runs (v1 and v2) and poll until complete."""
    import boto3

    region   = os.getenv("AWS_REGION", "us-east-1")
    bucket   = os.environ["S3_BUCKET_NAME"]
    job_name = os.getenv("GLUE_JOB_NAME", "schema-drift-demo-glue-job")
    glue     = boto3.client("glue", region_name=region)

    versions = [
        {
            "--input-s3-path":  f"s3://{bucket}/raw/v1/",
            "--output-s3-path": f"s3://{bucket}/processed/v1/",
            "--version":        "v1",
        },
        {
            "--input-s3-path":  f"s3://{bucket}/raw/v2/",
            "--output-s3-path": f"s3://{bucket}/processed/v2/",
            "--version":        "v2",
        },
    ]

    for args in versions:
        version = args["--version"]
        log.info("Starting Glue job run: %s  version=%s", job_name, version)
        resp   = glue.start_job_run(JobName=job_name, Arguments=args)
        run_id = resp["JobRunId"]
        log.info("  Job run ID: %s", run_id)

        import time
        while True:
            state = glue.get_job_run(JobName=job_name, RunId=run_id)["JobRun"]["JobRunState"]
            log.info("  State: %s", state)
            if state in ("SUCCEEDED",):
                log.info("  Glue job %s completed successfully.", version)
                time.sleep(10)  # brief cool-down before next run
                break
            if state in ("FAILED", "ERROR", "TIMEOUT", "STOPPED"):
                log.error("  Glue job %s ended with state: %s", version, state)
                sys.exit(1)
            time.sleep(15)


def cmd_load() -> None:
    from pipeline.load_to_redshift import main
    main()


def cmd_agent() -> None:
    """
    Production path: runs the three-tier cost router.
      Tier 1 — schema identical        → logs NO_DRIFT, no LLM
      Tier 2 — additive changes only   → auto ALTER TABLE, no LLM
      Tier 3 — renames / drops / types → routes to Haiku or Sonnet
    """
    from agent.router import route
    result = route()

    print("\n" + "=" * 70)
    print(f"DRIFT AGENT RESULT  |  tier={result.tier}  outcome={result.outcome}")
    print("=" * 70)
    print(f"Cost note : {result.cost_note}")
    if result.analysis:
        print(f"Severity  : {result.analysis.severity}")
    if result.agent_report:
        print("\nAgent report:")
        print(result.agent_report)
    print("=" * 70)


def cmd_agent_direct() -> None:
    """Bypass the router — call Sonnet directly.  For testing / debugging."""
    from agent.drift_agent import run_drift_detection
    result = run_drift_detection()
    print("\n" + "=" * 70)
    print("DRIFT AGENT REPORT  (direct — no cost routing)")
    print("=" * 70)
    print(result)
    print("=" * 70)


def cmd_pipeline() -> None:
    log.info("Running pipeline: download → upload → glue → load")
    cmd_download()
    cmd_upload()
    cmd_glue()
    cmd_load()
    log.info("Pipeline complete.")


def cmd_all() -> None:
    cmd_pipeline()
    cmd_agent()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

COMMANDS: dict[str, tuple] = {
    "setup":        (cmd_setup,        "Provision all AWS resources"),
    "download":     (cmd_download,     "Download HuggingFace dataset → local CSVs"),
    "upload":       (cmd_upload,       "Upload CSVs to S3 raw/"),
    "glue":         (cmd_glue,         "Trigger Glue ETL job on AWS (v1 and v2)"),
    "load":         (cmd_load,         "Load Parquet → Redshift + register schema"),
    "agent":        (cmd_agent,        "Run drift agent via cost router (Tier 1→2→3)"),
    "agent-direct": (cmd_agent_direct, "Run drift agent directly with Sonnet (no routing)"),
    "teardown":     (cmd_teardown,     "Delete all schema-drift-demo-* AWS resources"),
    "pipeline":     (cmd_pipeline,     "download → upload → glue → load"),
    "all":          (cmd_all,          "Full pipeline + agent"),
}


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="run.py",
        description="schema-drift-agent-aws — AWS data pipeline with AI schema drift detection",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="\n".join(f"  {k:<12} {v}" for k, (_, v) in COMMANDS.items()),
    )
    parser.add_argument("command", choices=list(COMMANDS), metavar="command")
    args = parser.parse_args()

    fn, _ = COMMANDS[args.command]
    try:
        fn()
    except KeyboardInterrupt:
        log.info("Interrupted.")
        sys.exit(1)
    except Exception as exc:
        log.error("Command '%s' failed: %s", args.command, exc)
        raise


if __name__ == "__main__":
    main()
