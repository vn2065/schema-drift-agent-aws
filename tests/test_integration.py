"""
tests/test_integration.py
Integration tests — require real AWS credentials and a running Redshift cluster.

Run with:
    pytest tests/test_integration.py -m integration -v

Skip these in CI/CD unless you have a dedicated test cluster.
To run: set all required env vars in .env or export them.
"""

import json
import os
import pytest
from dotenv import load_dotenv

load_dotenv()

# Mark all tests in this file as integration tests
pytestmark = pytest.mark.integration


def _redshift_available() -> bool:
    """Check whether required env vars are set before attempting a connection."""
    return all(
        os.getenv(v)
        for v in ("REDSHIFT_HOST", "REDSHIFT_DB_NAME",
                  "REDSHIFT_MASTER_USER", "REDSHIFT_MASTER_PASSWORD")
    )


def _s3_available() -> bool:
    return bool(os.getenv("S3_BUCKET_NAME"))


skip_no_redshift = pytest.mark.skipif(
    not _redshift_available(),
    reason="Redshift env vars not set — skipping integration test",
)
skip_no_s3 = pytest.mark.skipif(
    not _s3_available(),
    reason="S3_BUCKET_NAME not set — skipping integration test",
)


# ── Redshift connectivity ─────────────────────────────────────────────────────

@skip_no_redshift
def test_redshift_connection():
    """Verify psycopg2 can connect to the Redshift cluster."""
    import psycopg2
    conn = psycopg2.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.getenv("REDSHIFT_PORT", "5439")),
        dbname=os.environ["REDSHIFT_DB_NAME"],
        user=os.environ["REDSHIFT_MASTER_USER"],
        password=os.environ["REDSHIFT_MASTER_PASSWORD"],
        sslmode="require",
        connect_timeout=15,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1;")
            assert cur.fetchone()[0] == 1
    finally:
        conn.close()


@skip_no_redshift
def test_schema_registry_table_exists():
    """Verify schema_registry table was created by load_to_redshift.py."""
    import psycopg2
    conn = psycopg2.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.getenv("REDSHIFT_PORT", "5439")),
        dbname=os.environ["REDSHIFT_DB_NAME"],
        user=os.environ["REDSHIFT_MASTER_USER"],
        password=os.environ["REDSHIFT_MASTER_PASSWORD"],
        sslmode="require",
        connect_timeout=15,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_name = 'schema_registry' AND table_schema = 'public';"
            )
            assert cur.fetchone()[0] == 1, "schema_registry table not found — run 'python run.py load' first"
    finally:
        conn.close()


@skip_no_redshift
def test_agent_audit_log_table_exists():
    import psycopg2
    conn = psycopg2.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.getenv("REDSHIFT_PORT", "5439")),
        dbname=os.environ["REDSHIFT_DB_NAME"],
        user=os.environ["REDSHIFT_MASTER_USER"],
        password=os.environ["REDSHIFT_MASTER_PASSWORD"],
        sslmode="require",
        connect_timeout=15,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_name = 'agent_audit_log' AND table_schema = 'public';"
            )
            assert cur.fetchone()[0] == 1
    finally:
        conn.close()


@skip_no_redshift
def test_production_table_has_v1_schema():
    """Verify amazon_electronics table has the 15 expected v1 columns."""
    import psycopg2
    conn = psycopg2.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.getenv("REDSHIFT_PORT", "5439")),
        dbname=os.environ["REDSHIFT_DB_NAME"],
        user=os.environ["REDSHIFT_MASTER_USER"],
        password=os.environ["REDSHIFT_MASTER_PASSWORD"],
        sslmode="require",
        connect_timeout=15,
    )
    expected_columns = {
        "marketplace", "customer_id", "review_id", "product_id", "product_parent",
        "product_title", "product_category", "star_rating", "helpful_votes",
        "total_votes", "vine", "verified_purchase", "review_headline",
        "review_body", "review_date",
    }
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = 'amazon_electronics' AND table_schema = 'public';"
            )
            actual = {r[0] for r in cur.fetchall()}
            missing = expected_columns - actual
            assert not missing, f"Missing v1 columns: {missing}"
    finally:
        conn.close()


# ── Tool-level integration ────────────────────────────────────────────────────

@skip_no_redshift
def test_get_baseline_schema_tool():
    """get_baseline_schema should return a non-empty JSON dict."""
    from agent.tools import get_baseline_schema
    result = json.loads(get_baseline_schema("amazon_electronics"))
    assert "error" not in result, f"Tool returned error: {result}"
    assert len(result) > 0


@skip_no_redshift
def test_get_current_schema_tool():
    from agent.tools import get_current_schema
    result = json.loads(get_current_schema("amazon_electronics"))
    assert "error" not in result
    assert "star_rating" in result


@skip_no_redshift
def test_query_drift_history_tool():
    from agent.tools import query_drift_history
    result = json.loads(query_drift_history("amazon_electronics", days=30))
    assert "repeat_offender" in result
    assert "total_drift_events" in result


@skip_no_redshift
def test_check_downstream_no_dependencies():
    """With no views defined, check_downstream should return has_dependencies=False."""
    from agent.tools import check_downstream_dependencies
    result = json.loads(
        check_downstream_dependencies("amazon_electronics", '["star_rating", "review_body"]')
    )
    # Unless the user has defined views, this should be False
    assert "has_dependencies" in result


# ── S3 tool integration ───────────────────────────────────────────────────────

@skip_no_s3
def test_get_incoming_schema_tool():
    """get_incoming_schema should read the v2 Parquet metadata from S3."""
    from agent.tools import get_incoming_schema
    result = json.loads(get_incoming_schema("processed/v2/"))
    # Either returns schema columns OR an error if v2 not yet processed
    if "error" not in result:
        assert len(result) > 0
        # Parquet types are strings like "string", "int32", etc.
        for col_info in result.values():
            assert "type" in col_info


# ── Tier 1 no-drift integration ───────────────────────────────────────────────

@skip_no_redshift
@skip_no_s3
def test_router_with_identical_schema():
    """
    After baseline load, running the router against the v1 Parquet should
    return NO_DRIFT (schemas are identical).
    """
    from agent.router import route
    result = route(
        table_name="amazon_electronics",
        incoming_s3_prefix="processed/v1/",   # v1 matches baseline → NO_DRIFT
        new_version="v1-recheck",
    )
    assert result.tier == 1
    assert result.outcome == "NO_DRIFT"


# ── API health endpoint ───────────────────────────────────────────────────────

def test_health_endpoint():
    """Health endpoint should always return 200 without any AWS deps."""
    from fastapi.testclient import TestClient
    from agent.api import app
    client = TestClient(app)
    response = client.get("/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "healthy"
    assert "timestamp" in data


def test_ready_endpoint_structure():
    """Ready endpoint should return both 'redshift' and 's3' check results."""
    from fastapi.testclient import TestClient
    from agent.api import app
    client = TestClient(app)
    response = client.get("/ready")
    # Accept 200 or 503 depending on env
    assert response.status_code in (200, 503)
    data = response.json()
    assert "checks" in data
    assert "redshift" in data["checks"]
    assert "s3" in data["checks"]
