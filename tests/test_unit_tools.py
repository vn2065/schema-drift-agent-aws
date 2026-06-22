"""
tests/test_unit_tools.py
Unit tests for agent/tools.py pure functions and guardrails.
No real AWS/Redshift connections — all external calls are mocked.
"""

import json
import pytest
from unittest.mock import MagicMock, patch, call


# ── compare_schemas ──────────────────────────────────────────────────────────

class TestCompareSchemas:
    """compare_schemas is a pure Python function — no mocking needed."""

    def _call(self, baseline_json, incoming_json):
        from agent.tools import compare_schemas
        return json.loads(compare_schemas(baseline_json, incoming_json))

    def test_identical_schemas_no_drift(self, baseline_json):
        result = self._call(baseline_json, baseline_json)
        assert result["drift_detected"] is False
        assert result["severity"] == "LOW"          # LOW = additive only (no changes at all)
        assert result["added_columns"] == []
        assert result["dropped_columns"] == []
        assert result["type_changes"] == []

    def test_added_column_is_low(self, baseline_json, incoming_json_additive):
        result = self._call(baseline_json, incoming_json_additive)
        assert result["drift_detected"] is True
        assert result["severity"] == "LOW"
        assert "sentiment_score" in result["added_columns"]
        assert result["dropped_columns"] == []

    def test_dropped_column_is_high(self, baseline_schema, baseline_json):
        # Remove marketplace from incoming
        incoming = dict(baseline_schema)
        del incoming["marketplace"]
        result = self._call(baseline_json, json.dumps(incoming))
        assert result["severity"] == "HIGH"
        assert "marketplace" in result["dropped_columns"]

    def test_type_change_is_high(self, baseline_schema, baseline_json):
        # star_rating: integer → string
        incoming = dict(baseline_schema)
        incoming["star_rating"] = {"type": "string", "nullable": True}
        result = self._call(baseline_json, json.dumps(incoming))
        assert result["severity"] == "HIGH"
        assert any(c["column"] == "star_rating" for c in result["type_changes"])

    def test_type_normalization_no_false_positive(self, baseline_schema, baseline_json):
        # character varying vs string — same type, should NOT be detected as drift
        incoming = dict(baseline_schema)
        incoming["review_body"] = {"type": "string", "nullable": True}
        result = self._call(baseline_json, json.dumps(incoming))
        # Should be no type change for review_body
        type_change_cols = [c["column"] for c in result["type_changes"]]
        assert "review_body" not in type_change_cols

    def test_type_normalization_int32_vs_integer(self, baseline_schema, baseline_json):
        incoming = dict(baseline_schema)
        incoming["star_rating"] = {"type": "int32", "nullable": True}
        result = self._call(baseline_json, json.dumps(incoming))
        type_change_cols = [c["column"] for c in result["type_changes"]]
        assert "star_rating" not in type_change_cols

    def test_rename_detected_as_medium(self, baseline_schema, baseline_json):
        # Drop review_body, add review_text — should be MEDIUM (possible rename)
        incoming = dict(baseline_schema)
        del incoming["review_body"]
        incoming["review_text"] = {"type": "string", "nullable": True}
        result = self._call(baseline_json, json.dumps(incoming))
        assert len(result["possible_renames"]) > 0
        rename = result["possible_renames"][0]
        assert rename["from"] == "review_body"
        assert rename["to"] == "review_text"

    def test_false_rename_not_detected(self, baseline_schema, baseline_json):
        # Drop review_body, add a completely unrelated column
        incoming = dict(baseline_schema)
        del incoming["review_body"]
        incoming["purchase_amount"] = {"type": "double", "nullable": True}
        result = self._call(baseline_json, json.dumps(incoming))
        # Should not be flagged as rename
        rename_pairs = [(r["from"], r["to"]) for r in result["possible_renames"]]
        assert ("review_body", "purchase_amount") not in rename_pairs

    def test_baseline_error_json(self, incoming_json_v2):
        result = self._call(json.dumps({"error": "not found"}), incoming_json_v2)
        assert "error" in result

    def test_incoming_error_json(self, baseline_json):
        result = self._call(baseline_json, json.dumps({"error": "no parquet"}))
        assert "error" in result

    def test_column_counts(self, baseline_json, incoming_json_v2):
        result = self._call(baseline_json, incoming_json_v2)
        assert result["baseline_column_count"] == 15
        # v2 has: -marketplace, -review_body, +sentiment_score, +review_text = same count
        assert result["incoming_column_count"] == 15


# ── execute_alter_table guardrails ───────────────────────────────────────────

class TestExecuteAlterTableGuardrails:
    def test_rejects_drop_table(self):
        from agent.tools import execute_alter_table
        result = json.loads(execute_alter_table("DROP TABLE amazon_electronics"))
        assert result["success"] is False
        assert "Only ALTER TABLE" in result["error"]

    def test_rejects_truncate(self):
        from agent.tools import execute_alter_table
        result = json.loads(execute_alter_table("TRUNCATE TABLE amazon_electronics"))
        assert result["success"] is False

    def test_rejects_delete(self):
        from agent.tools import execute_alter_table
        result = json.loads(execute_alter_table("DELETE FROM amazon_electronics"))
        assert result["success"] is False

    def test_rejects_select(self):
        from agent.tools import execute_alter_table
        result = json.loads(execute_alter_table("SELECT * FROM amazon_electronics"))
        assert result["success"] is False

    @patch("agent.tools._get_conn")
    def test_idempotent_add_column_skips_if_exists(self, mock_get_conn):
        """When column already exists, should return success=True with skipped=True."""
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_cur.fetchone.return_value = (1,)  # column exists
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cur)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_get_conn.return_value = mock_conn

        from agent.tools import execute_alter_table
        result = json.loads(
            execute_alter_table("ALTER TABLE amazon_electronics ADD COLUMN sentiment_score FLOAT")
        )
        assert result["success"] is True
        assert result.get("skipped") is True

    @patch("agent.tools._get_conn")
    def test_executes_add_column_when_not_exists(self, mock_get_conn):
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        # First call: idempotency check returns None (column does not exist)
        mock_cur.fetchone.return_value = None
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cur)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_get_conn.return_value = mock_conn

        from agent.tools import execute_alter_table
        result = json.loads(
            execute_alter_table("ALTER TABLE amazon_electronics ADD COLUMN sentiment_score FLOAT")
        )
        assert result["success"] is True
        assert result.get("skipped") is None


# ── send_drift_alert ─────────────────────────────────────────────────────────

class TestSendDriftAlert:
    def test_log_only_when_no_sns_arn(self, monkeypatch):
        monkeypatch.setenv("SNS_TOPIC_ARN", "")
        from agent import tools
        import importlib
        importlib.reload(tools)

        result = json.loads(tools.send_drift_alert("test message", severity="HIGH"))
        assert result["success"] is True
        assert result["method"] == "log_only"

    @patch("agent.tools.boto3")
    def test_publishes_to_sns_when_arn_set(self, mock_boto3, monkeypatch):
        monkeypatch.setenv("SNS_TOPIC_ARN", "arn:aws:sns:us-east-1:123:test-topic")
        mock_sns = MagicMock()
        mock_sns.publish.return_value = {"MessageId": "abc123"}
        mock_boto3.client.return_value = mock_sns

        from agent import tools
        import importlib
        importlib.reload(tools)
        # Re-inject the boto3 mock after reload (reload overwrites the @patch binding)
        tools.boto3 = mock_boto3
        tools.SNS_TOPIC_ARN = "arn:aws:sns:us-east-1:123:test-topic"

        result = json.loads(tools.send_drift_alert("critical drift!", severity="CRITICAL"))
        assert result["success"] is True
        assert result["message_id"] == "abc123"
        assert result["severity"] == "CRITICAL"


# ── quarantine_data ──────────────────────────────────────────────────────────

class TestQuarantineData:
    @patch("agent.tools.boto3")
    def test_quarantine_raw_prefix(self, mock_boto3, monkeypatch):
        monkeypatch.setenv("S3_BUCKET_NAME", "test-bucket")
        mock_s3 = MagicMock()
        mock_boto3.client.return_value = mock_s3

        from agent import tools
        importlib = __import__("importlib")
        importlib.reload(tools)
        # Re-inject the boto3 mock after reload (reload overwrites the @patch binding)
        tools.boto3 = mock_boto3
        tools.BUCKET = "test-bucket"

        result = json.loads(
            tools.quarantine_data("raw/v2/amazon_electronics_v2_drifted.csv", "type drift")
        )
        assert result["success"] is True
        assert result["quarantine_key"] == "quarantine/v2/amazon_electronics_v2_drifted.csv"

    @patch("agent.tools.boto3")
    def test_quarantine_non_raw_prefix(self, mock_boto3, monkeypatch):
        monkeypatch.setenv("S3_BUCKET_NAME", "test-bucket")
        mock_s3 = MagicMock()
        mock_boto3.client.return_value = mock_s3

        from agent import tools
        tools.BUCKET = "test-bucket"

        result = json.loads(
            tools.quarantine_data("processed/v2/data.parquet", "schema mismatch")
        )
        assert result["success"] is True
        assert result["quarantine_key"].startswith("quarantine/")

    def test_no_bucket_returns_error(self, monkeypatch):
        from agent import tools
        tools.BUCKET = ""
        result = json.loads(tools.quarantine_data("raw/v2/file.csv", "test"))
        assert result["success"] is False
        assert "S3_BUCKET_NAME" in result["error"]


# ── rollback_schema_change ───────────────────────────────────────────────────

class TestRollbackSchemaChange:
    def test_empty_columns_returns_success(self, monkeypatch):
        monkeypatch.setenv("S3_BUCKET_NAME", "test-bucket")
        from agent import tools
        tools.BUCKET = "test-bucket"
        result = json.loads(tools.rollback_schema_change("snapshots/snap.json", "[]"))
        assert result["success"] is True
        assert result["dropped"] == []

    def test_no_bucket_returns_error(self):
        from agent import tools
        tools.BUCKET = ""
        result = json.loads(
            tools.rollback_schema_change("snapshots/snap.json", '["sentiment_score"]')
        )
        assert result["success"] is False
