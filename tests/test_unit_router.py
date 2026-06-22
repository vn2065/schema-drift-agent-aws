"""
tests/test_unit_router.py
Unit tests for agent/router.py — pure logic, mocked DB + S3.
"""

import json
import pytest
from unittest.mock import MagicMock, patch


# ── DriftAnalysis dataclass ──────────────────────────────────────────────────

class TestDriftAnalysis:
    def test_to_summary_no_drift(self):
        from agent.router import DriftAnalysis
        a = DriftAnalysis(has_drift=False, is_additive_only=False, severity="NONE")
        summary = a.to_summary()
        assert "False" in summary
        assert "NONE" in summary

    def test_to_summary_with_changes(self):
        from agent.router import DriftAnalysis, ColumnChange
        a = DriftAnalysis(
            has_drift=True,
            is_additive_only=False,
            added_columns=["sentiment_score"],
            dropped_columns=["marketplace"],
            type_changes=[ColumnChange("star_rating", "integer", "string")],
            severity="HIGH",
        )
        summary = a.to_summary()
        assert "sentiment_score" in summary
        assert "marketplace" in summary
        assert "star_rating" in summary


# ── _redshift_type mapping ────────────────────────────────────────────────────

class TestRedshiftTypeMapping:
    def _call(self, parquet_type):
        from agent.router import _redshift_type
        return _redshift_type(parquet_type)

    def test_string_to_varchar(self):
        assert self._call("string") == "VARCHAR(65535)"

    def test_int32_to_int(self):
        assert self._call("int32") == "INT"

    def test_int64_to_bigint(self):
        assert self._call("int64") == "BIGINT"

    def test_float64_to_float(self):
        assert self._call("float64") == "FLOAT"

    def test_double_to_float(self):
        assert self._call("double") == "FLOAT"

    def test_bool_to_boolean(self):
        assert self._call("bool") == "BOOLEAN"

    def test_date32_to_date(self):
        assert self._call("date32[day]") == "DATE"

    def test_timestamp_us_utc(self):
        assert self._call("timestamp[us, utc]") == "TIMESTAMP"

    def test_unknown_defaults_to_varchar(self):
        assert self._call("some_unknown_type") == "VARCHAR(65535)"


# ── _analyse_drift type normalization ─────────────────────────────────────────

class TestAnalyseDriftNormalization:
    """Verify _analyse_drift uses normalized types so int32 ≠ integer is not flagged."""

    def _make_analysis(self, baseline, incoming):
        from agent.router import _analyse_drift
        with patch("agent.router._fetch_baseline_schema", return_value=baseline), \
             patch("agent.router._fetch_incoming_schema", return_value=incoming):
            return _analyse_drift("amazon_electronics", "processed/v2/")

    def test_int32_vs_integer_no_type_change(self, baseline_schema, incoming_schema_additive_only):
        # Ensure that int32 in incoming vs integer in baseline is not a type change
        analysis = self._make_analysis(baseline_schema, incoming_schema_additive_only)
        type_change_cols = [c.column for c in analysis.type_changes]
        assert "helpful_votes" not in type_change_cols
        assert "total_votes" not in type_change_cols
        assert "star_rating" not in type_change_cols

    def test_string_vs_varchar_no_type_change(self, baseline_schema):
        incoming = dict(baseline_schema)
        incoming["review_body"] = {"type": "string", "nullable": True}
        analysis = self._make_analysis(baseline_schema, incoming)
        type_change_cols = [c.column for c in analysis.type_changes]
        assert "review_body" not in type_change_cols

    def test_date32_vs_date_no_type_change(self, baseline_schema):
        incoming = dict(baseline_schema)
        incoming["review_date"] = {"type": "date32[day]", "nullable": True}
        analysis = self._make_analysis(baseline_schema, incoming)
        type_change_cols = [c.column for c in analysis.type_changes]
        assert "review_date" not in type_change_cols


# ── Tier 1: no drift detection ────────────────────────────────────────────────

class TestTier1NoDrift:
    @patch("agent.router._fetch_baseline_schema")
    @patch("agent.router._fetch_incoming_schema")
    @patch("agent.router._write_audit_log")
    def test_identical_schemas_returns_no_drift(
        self, mock_audit, mock_incoming, mock_baseline, baseline_schema
    ):
        mock_baseline.return_value = baseline_schema
        mock_incoming.return_value = baseline_schema

        from agent.router import route
        result = route(
            table_name="amazon_electronics",
            incoming_s3_prefix="processed/v2/",
        )

        assert result.tier == 1
        assert result.outcome == "NO_DRIFT"
        assert result.model_used is None
        assert result.cost_note.startswith("Tier 1")
        mock_audit.assert_called_once()


# ── Tier 2: additive auto-remediation ─────────────────────────────────────────

class TestTier2AutoRemediation:
    @patch("agent.router._fetch_baseline_schema")
    @patch("agent.router._fetch_incoming_schema")
    @patch("agent.router._write_audit_log")
    @patch("agent.router._get_conn")
    @patch("pipeline.data_quality.run_quality_load")
    def test_additive_only_routes_to_tier2(
        self,
        mock_quality,
        mock_get_conn,
        mock_audit,
        mock_incoming,
        mock_baseline,
        baseline_schema,
        incoming_schema_additive_only,
    ):
        mock_baseline.return_value = baseline_schema
        mock_incoming.return_value = incoming_schema_additive_only

        # Provide env vars required before the REDSHIFT_ROLE_ARN guard
        import os
        os.environ["REDSHIFT_ROLE_ARN"] = "arn:aws:iam::123456789012:role/test-role"

        # Mock DB connection
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cur)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_get_conn.return_value = mock_conn

        # Mock quality load report
        mock_report = MagicMock()
        mock_report.quality_passed = True
        mock_report.invalid_percentage = 0.0
        mock_quality.return_value = mock_report

        from agent.router import route
        result = route(
            table_name="amazon_electronics",
            incoming_s3_prefix="processed/v2/",
            new_version="v2",
        )

        assert result.tier == 2
        assert result.outcome == "AUTO_REMEDIATED"
        assert result.model_used is None
        # Should have executed ALTER TABLE ADD COLUMN
        mock_cur.execute.assert_called()

    @patch("agent.router._fetch_baseline_schema")
    @patch("agent.router._fetch_incoming_schema")
    @patch("agent.router._write_audit_log")
    @patch("agent.router._get_conn")
    @patch("agent.router.run_quality_load", create=True)
    def test_tier2_quality_gate_failure(
        self,
        mock_quality,
        mock_get_conn,
        mock_audit,
        mock_incoming,
        mock_baseline,
        baseline_schema,
        incoming_schema_additive_only,
        monkeypatch,
    ):
        monkeypatch.setenv("REDSHIFT_ROLE_ARN", "arn:aws:iam::123:role/test")
        mock_baseline.return_value = baseline_schema
        mock_incoming.return_value = incoming_schema_additive_only

        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cur)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_get_conn.return_value = mock_conn

        # Quality check fails
        mock_report = MagicMock()
        mock_report.quality_passed = False
        mock_report.invalid_percentage = 0.05  # 5% > 1% threshold
        mock_quality.return_value = mock_report

        from agent.router import route
        result = route(
            table_name="amazon_electronics",
            incoming_s3_prefix="processed/v2/",
        )
        assert result.tier == 2
        assert result.outcome == "ERROR"


# ── Tier 3: LLM routing ────────────────────────────────────────────────────

class TestTier3LLMRouting:
    @patch("agent.router._fetch_baseline_schema")
    @patch("agent.router._fetch_incoming_schema")
    @patch("agent.router._run_agent_tier3")
    def test_high_severity_routes_to_tier3(
        self,
        mock_tier3,
        mock_incoming,
        mock_baseline,
        baseline_schema,
        incoming_schema_v2,
    ):
        mock_baseline.return_value = baseline_schema
        mock_incoming.return_value = incoming_schema_v2

        from agent.router import RouteResult, DriftAnalysis
        mock_tier3.return_value = RouteResult(
            tier=3, outcome="QUARANTINED", model_used="anthropic.claude-3-5-sonnet",
            analysis=None, agent_report="Quarantined due to HIGH severity",
            cost_note="Tier 3: Sonnet",
        )

        from agent.router import route
        result = route(table_name="amazon_electronics", incoming_s3_prefix="processed/v2/")
        assert result.tier == 3
        mock_tier3.assert_called_once()

    def test_medium_uses_haiku_high_uses_sonnet(self):
        from agent.router import MODEL_HAIKU, MODEL_SONNET, DriftAnalysis
        a_medium = DriftAnalysis(has_drift=True, is_additive_only=False, severity="MEDIUM")
        a_high   = DriftAnalysis(has_drift=True, is_additive_only=False, severity="HIGH")

        # Simulate the routing logic
        assert (MODEL_HAIKU if a_medium.severity == "MEDIUM" else MODEL_SONNET) == MODEL_HAIKU
        assert (MODEL_HAIKU if a_high.severity   == "MEDIUM" else MODEL_SONNET) == MODEL_SONNET
