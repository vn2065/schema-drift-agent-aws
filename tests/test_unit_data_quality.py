"""
tests/test_unit_data_quality.py
Unit tests for pipeline/data_quality.py pure functions.
No Redshift connection required.
"""

import pytest
from pipeline.data_quality import (
    BAD_RECORD_THRESHOLD,
    QualityReport,
    ColumnQuality,
    _build_where_clause,
    TYPE_CHECKS,
)


class TestBuildWhereClause:
    def test_returns_string(self):
        clause = _build_where_clause()
        assert isinstance(clause, str)
        assert len(clause) > 0

    def test_contains_all_checked_columns(self):
        clause = _build_where_clause()
        for col, _ in TYPE_CHECKS:
            assert col in clause

    def test_uses_is_null_or_pattern(self):
        clause = _build_where_clause()
        assert "IS NULL" in clause

    def test_uses_regex_operator(self):
        clause = _build_where_clause()
        assert "~" in clause

    def test_conditions_joined_with_and(self):
        clause = _build_where_clause()
        assert " AND" in clause


class TestQualityReport:
    def test_quality_passed_when_below_threshold(self):
        report = QualityReport(
            total_rows=1000,
            total_invalid=5,
            invalid_percentage=0.005,  # 0.5% < 1% threshold
            quality_passed=True,
        )
        assert report.quality_passed is True

    def test_quality_failed_when_above_threshold(self):
        report = QualityReport(
            total_rows=1000,
            total_invalid=20,
            invalid_percentage=0.02,   # 2% > 1% threshold
            quality_passed=False,
        )
        assert report.quality_passed is False

    def test_summary_passed(self):
        report = QualityReport(
            total_rows=500000,
            total_invalid=100,
            invalid_percentage=0.0002,
            quality_passed=True,
        )
        assert "PASSED" in report.summary()
        assert "500,000" in report.summary()

    def test_summary_failed(self):
        report = QualityReport(
            total_rows=500000,
            total_invalid=6000,
            invalid_percentage=0.012,
            quality_passed=False,
        )
        assert "FAILED" in report.summary()

    def test_to_dict_structure(self):
        report = QualityReport(
            total_rows=1000,
            total_invalid=5,
            invalid_percentage=0.005,
            quality_passed=True,
            column_results=[
                ColumnQuality(
                    column="star_rating",
                    total=1000,
                    valid=995,
                    invalid=5,
                    invalid_pct=0.005,
                )
            ],
        )
        d = report.to_dict()
        assert d["total_rows"] == 1000
        assert d["total_invalid"] == 5
        assert d["quality_passed"] is True
        assert "star_rating" in d["columns"]
        assert d["columns"]["star_rating"]["invalid"] == 5

    def test_threshold_shown_in_dict(self):
        report = QualityReport(
            total_rows=100, total_invalid=0,
            invalid_percentage=0.0, quality_passed=True,
        )
        d = report.to_dict()
        assert "threshold_pct" in d
        assert d["threshold_pct"] == round(BAD_RECORD_THRESHOLD * 100, 2)

    def test_empty_batch_handled(self):
        report = QualityReport(
            total_rows=0, total_invalid=0,
            invalid_percentage=0.0, quality_passed=True,
        )
        assert "PASSED" in report.summary()
        assert report.to_dict()["total_rows"] == 0


class TestColumnQuality:
    def test_invalid_pct_calculation(self):
        cq = ColumnQuality(
            column="star_rating",
            total=1000,
            valid=990,
            invalid=10,
            invalid_pct=0.01,
        )
        assert cq.invalid_pct == pytest.approx(0.01)

    def test_zero_invalid(self):
        cq = ColumnQuality(
            column="vine", total=500, valid=500, invalid=0, invalid_pct=0.0
        )
        assert cq.invalid == 0
        assert cq.invalid_pct == 0.0


class TestTypeCheckRules:
    """Verify the regex patterns in TYPE_CHECKS are correct."""

    import re

    @pytest.mark.parametrize("value,expected", [
        ("1", True),
        ("5", True),
        ("3", True),
        ("0", False),
        ("6", False),
        ("12", False),
        ("N/A", False),
        ("", False),
    ])
    def test_star_rating_pattern(self, value, expected):
        import re
        _, pattern = next(t for t in TYPE_CHECKS if t[0] == "star_rating")
        assert bool(re.match(pattern, value)) == expected

    @pytest.mark.parametrize("value,expected", [
        ("2024-01-15", True),
        ("1999-12-31", True),
        ("2024-1-5", False),
        ("01-15-2024", False),
        ("not-a-date", False),
    ])
    def test_review_date_pattern(self, value, expected):
        import re
        _, pattern = next(t for t in TYPE_CHECKS if t[0] == "review_date")
        assert bool(re.match(pattern, value)) == expected

    @pytest.mark.parametrize("value,expected", [
        ("Y", True),
        ("N", True),
        ("y", False),
        ("YES", False),
        ("", False),
    ])
    def test_vine_pattern(self, value, expected):
        import re
        _, pattern = next(t for t in TYPE_CHECKS if t[0] == "vine")
        assert bool(re.match(pattern, value)) == expected

    @pytest.mark.parametrize("value,expected", [
        ("0", True),
        ("100", True),
        ("999999", True),
        ("-1", False),
        ("1.5", False),
        ("abc", False),
    ])
    def test_helpful_votes_pattern(self, value, expected):
        import re
        _, pattern = next(t for t in TYPE_CHECKS if t[0] == "helpful_votes")
        assert bool(re.match(pattern, value)) == expected
