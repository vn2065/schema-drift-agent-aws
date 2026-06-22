"""
agent/api.py
FastAPI HTTP wrapper — exposes the drift agent as a containerised service
for deployment on Amazon ECS Fargate or Bedrock AgentCore.

Endpoints
─────────
  GET  /health          Liveness probe (ECS + AgentCore health checks)
  GET  /ready           Readiness probe (checks DB + S3 connectivity)
  POST /invoke          Bedrock AgentCore invocation format
  POST /run             Simplified HTTP invocation for direct testing
  GET  /status/{run_id} Query agent_audit_log for a specific run
"""

import json
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Optional

import psycopg2
import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

REGION  = os.getenv("AWS_REGION", "us-east-1")
BUCKET  = os.getenv("S3_BUCKET_NAME", "")


# ── Pydantic request/response models ────────────────────────────────────────

class InvokeRequest(BaseModel):
    """
    Bedrock AgentCore invocation format.
    inputText maps to the natural-language prompt sent to the agent.
    """
    inputText: str
    sessionId: Optional[str] = None
    enableTrace: bool = False
    # Optional overrides for the drift detection parameters
    table_name: str = "amazon_electronics"
    incoming_s3_prefix: str = "processed/v2/"
    raw_s3_key: str = "raw/v2/amazon_electronics_v2_drifted.csv"
    new_version: str = "v2"
    use_router: bool = True         # False = bypass cost router, call Sonnet directly


class RunRequest(BaseModel):
    """Simplified request body for /run endpoint (easier to use in testing)."""
    table_name: str = "amazon_electronics"
    incoming_s3_prefix: str = "processed/v2/"
    raw_s3_key: str = "raw/v2/amazon_electronics_v2_drifted.csv"
    new_version: str = "v2"
    use_router: bool = True


class HealthResponse(BaseModel):
    status: str
    timestamp: float
    version: str = "1.0.0"


# ── Connectivity probes ──────────────────────────────────────────────────────

def _probe_redshift() -> bool:
    try:
        conn = psycopg2.connect(
            host=os.environ["REDSHIFT_HOST"],
            port=int(os.getenv("REDSHIFT_PORT", "5439")),
            dbname=os.environ["REDSHIFT_DB_NAME"],
            user=os.environ["REDSHIFT_MASTER_USER"],
            password=os.environ["REDSHIFT_MASTER_PASSWORD"],
            sslmode="require",
            connect_timeout=5,
        )
        conn.close()
        return True
    except Exception as exc:
        log.warning("Redshift readiness probe failed: %s", exc)
        return False


def _probe_s3() -> bool:
    if not BUCKET:
        return False
    try:
        s3 = boto3.client("s3", region_name=REGION)
        s3.head_bucket(Bucket=BUCKET)
        return True
    except Exception as exc:
        log.warning("S3 readiness probe failed: %s", exc)
        return False


# ── Application lifecycle ────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("schema-drift-agent starting up (region=%s, bucket=%s)", REGION, BUCKET)
    yield
    log.info("schema-drift-agent shutting down")


app = FastAPI(
    title="Schema Drift Agent",
    description=(
        "AI-powered schema drift detection and remediation for the "
        "amazon_electronics Redshift pipeline. "
        "Powered by AWS Strands SDK + Amazon Bedrock Claude."
    ),
    version="1.0.0",
    lifespan=lifespan,
)


# ── Routes ───────────────────────────────────────────────────────────────────

@app.get("/health", response_model=HealthResponse, tags=["observability"])
async def health():
    """Liveness probe — returns 200 as long as the process is running."""
    return HealthResponse(status="healthy", timestamp=time.time())


@app.get("/ready", tags=["observability"])
async def ready():
    """
    Readiness probe — checks Redshift and S3 connectivity.
    Returns 200 only when both dependencies are reachable.
    ECS and AgentCore use this to stop routing traffic during cold starts.
    """
    checks = {
        "redshift": _probe_redshift(),
        "s3":       _probe_s3(),
    }
    all_ready = all(checks.values())
    status_code = 200 if all_ready else 503
    return JSONResponse(
        status_code=status_code,
        content={
            "status":    "ready" if all_ready else "not_ready",
            "checks":    checks,
            "timestamp": time.time(),
        },
    )


@app.post("/invoke", tags=["agent"])
async def invoke(request: InvokeRequest):
    """
    Bedrock AgentCore invocation endpoint.

    The agent runs the full drift detection workflow and returns
    a structured response containing the route result or direct
    agent report, along with trace information if requested.
    """
    start = time.time()
    log.info(
        "invoke: table=%s  prefix=%s  version=%s  use_router=%s",
        request.table_name, request.incoming_s3_prefix,
        request.new_version, request.use_router,
    )

    try:
        if request.use_router:
            from agent.router import route
            result = route(
                table_name=request.table_name,
                incoming_s3_prefix=request.incoming_s3_prefix,
                raw_s3_key=request.raw_s3_key,
                new_version=request.new_version,
            )
            output = {
                "tier":         result.tier,
                "outcome":      result.outcome,
                "model_used":   result.model_used,
                "cost_note":    result.cost_note,
                "severity":     result.analysis.severity if result.analysis else None,
                "agent_report": result.agent_report,
            }
        else:
            from agent.drift_agent import run_drift_detection
            report = run_drift_detection(
                table_name=request.table_name,
                incoming_s3_prefix=request.incoming_s3_prefix,
                raw_s3_key=request.raw_s3_key,
                new_version=request.new_version,
            )
            output = {"tier": 3, "outcome": "AGENT_DIRECT", "agent_report": report}

        elapsed = round(time.time() - start, 2)
        return {
            "output":      json.dumps(output),
            "sessionId":   request.sessionId,
            "elapsedSecs": elapsed,
            "trace":       output if request.enableTrace else None,
        }

    except Exception as exc:
        log.error("invoke failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/run", tags=["agent"])
async def run(request: RunRequest):
    """
    Simplified invocation for testing.  Same logic as /invoke
    without the AgentCore envelope format.
    """
    from agent.router import route
    from agent.drift_agent import run_drift_detection

    try:
        if request.use_router:
            result = route(
                table_name=request.table_name,
                incoming_s3_prefix=request.incoming_s3_prefix,
                raw_s3_key=request.raw_s3_key,
                new_version=request.new_version,
            )
            return {
                "tier":         result.tier,
                "outcome":      result.outcome,
                "model_used":   result.model_used,
                "cost_note":    result.cost_note,
                "severity":     result.analysis.severity if result.analysis else None,
                "agent_report": result.agent_report,
            }
        else:
            report = run_drift_detection(
                table_name=request.table_name,
                incoming_s3_prefix=request.incoming_s3_prefix,
                raw_s3_key=request.raw_s3_key,
                new_version=request.new_version,
            )
            return {"outcome": "AGENT_DIRECT", "agent_report": report}

    except Exception as exc:
        log.error("run failed: %s", exc, exc_info=True)
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/status/{run_id}", tags=["agent"])
async def get_run_status(run_id: str):
    """
    Retrieve the audit log entry for a specific agent run.
    Use the run_id returned by log_agent_action to look up the full record.
    """
    try:
        conn = psycopg2.connect(
            host=os.environ["REDSHIFT_HOST"],
            port=int(os.getenv("REDSHIFT_PORT", "5439")),
            dbname=os.environ["REDSHIFT_DB_NAME"],
            user=os.environ["REDSHIFT_MASTER_USER"],
            password=os.environ["REDSHIFT_MASTER_PASSWORD"],
            sslmode="require",
            connect_timeout=10,
        )
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT run_id, table_name, drift_detected, severity, "
                    "action_taken, outcome, logged_at "
                    "FROM agent_audit_log WHERE run_id = %s LIMIT 1;",
                    (run_id,),
                )
                row = cur.fetchone()
                if not row:
                    raise HTTPException(status_code=404, detail=f"run_id '{run_id}' not found")
                cols = ["run_id", "table_name", "drift_detected", "severity",
                        "action_taken", "outcome", "logged_at"]
                return dict(zip(cols, [str(v) for v in row]))
        finally:
            conn.close()
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("agent.api:app", host="0.0.0.0", port=8080, reload=False)
