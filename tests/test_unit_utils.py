"""
tests/test_unit_utils.py
Unit tests for agent/utils.py — no AWS credentials required.
"""

import time
import pytest
from unittest.mock import patch

from agent.utils import (
    normalize_type,
    column_similarity,
    columns_are_likely_rename,
    RENAME_SIMILARITY_THRESHOLD,
    retry,
)


# ── normalize_type ───────────────────────────────────────────────────────────

class TestNormalizeType:
    def test_character_varying_with_length(self):
        assert normalize_type("character varying(256)") == "varchar"

    def test_character_varying_no_length(self):
        assert normalize_type("character varying") == "varchar"

    def test_varchar(self):
        assert normalize_type("varchar") == "varchar"

    def test_string(self):
        assert normalize_type("string") == "varchar"

    def test_utf8(self):
        assert normalize_type("utf8") == "varchar"

    def test_integer(self):
        assert normalize_type("integer") == "integer"

    def test_int32(self):
        assert normalize_type("int32") == "integer"

    def test_int(self):
        assert normalize_type("int") == "integer"

    def test_bigint(self):
        assert normalize_type("bigint") == "bigint"

    def test_int64(self):
        assert normalize_type("int64") == "bigint"

    def test_double_precision(self):
        assert normalize_type("double precision") == "double precision"

    def test_float64(self):
        assert normalize_type("float64") == "double precision"

    def test_double(self):
        assert normalize_type("double") == "double precision"

    def test_boolean(self):
        assert normalize_type("boolean") == "boolean"

    def test_bool(self):
        assert normalize_type("bool") == "boolean"

    def test_date(self):
        assert normalize_type("date") == "date"

    def test_date32_day(self):
        assert normalize_type("date32[day]") == "date"

    def test_timestamp_without_timezone(self):
        assert normalize_type("timestamp without time zone") == "timestamp"

    def test_timestamp_parquet_suffix(self):
        assert normalize_type("timestamp[us, utc]") == "timestamp"

    def test_timestamp_us(self):
        assert normalize_type("timestamp[us]") == "timestamp"

    def test_case_insensitive(self):
        assert normalize_type("INTEGER") == "integer"
        assert normalize_type("VARCHAR") == "varchar"

    def test_empty_string(self):
        assert normalize_type("") == ""

    def test_unknown_type_passthrough(self):
        assert normalize_type("some_custom_type") == "some_custom_type"

    # The critical cases that were producing false-positive drift
    def test_redshift_int_equals_parquet_int32(self):
        assert normalize_type("integer") == normalize_type("int32")

    def test_redshift_varchar_equals_parquet_string(self):
        assert normalize_type("character varying") == normalize_type("string")

    def test_redshift_float_equals_parquet_float64(self):
        assert normalize_type("double precision") == normalize_type("float64")

    def test_redshift_date_equals_parquet_date32(self):
        assert normalize_type("date") == normalize_type("date32[day]")


# ── column_similarity + columns_are_likely_rename ────────────────────────────

class TestColumnSimilarity:
    def test_identical_columns(self):
        assert column_similarity("review_body", "review_body") == 1.0

    def test_rename_review_body_to_review_text(self):
        # This is the actual drift in v2 — should be detected as a rename
        sim = column_similarity("review_body", "review_text")
        assert sim >= RENAME_SIMILARITY_THRESHOLD, f"Expected rename detected: {sim:.3f}"

    def test_not_rename_review_body_to_review_headline(self):
        # Old 4-char substring heuristic would flag this as a rename (both contain "revi")
        # Levenshtein ratio correctly rejects it
        sim = column_similarity("review_body", "review_headline")
        assert sim < RENAME_SIMILARITY_THRESHOLD, f"Expected NOT a rename: {sim:.3f}"

    def test_not_rename_star_rating_to_sentiment_score(self):
        sim = column_similarity("star_rating", "sentiment_score")
        assert sim < RENAME_SIMILARITY_THRESHOLD

    def test_not_rename_marketplace_to_product_id(self):
        sim = column_similarity("marketplace", "product_id")
        assert sim < RENAME_SIMILARITY_THRESHOLD

    def test_similar_column_names(self):
        assert column_similarity("user_id", "userid") >= RENAME_SIMILARITY_THRESHOLD

    def test_zero_similarity_different_strings(self):
        # Short strings with no shared characters
        sim = column_similarity("abc", "xyz")
        assert sim < 0.5

    def test_columns_are_likely_rename_true(self):
        assert columns_are_likely_rename("review_body", "review_text") is True

    def test_columns_are_likely_rename_false(self):
        assert columns_are_likely_rename("review_body", "sentiment_score") is False

    def test_empty_strings(self):
        assert column_similarity("", "") == 1.0


# ── retry decorator ──────────────────────────────────────────────────────────

class TestRetryDecorator:
    def test_succeeds_first_attempt(self):
        calls = []

        @retry(max_attempts=3)
        def fn():
            calls.append(1)
            return "ok"

        result = fn()
        assert result == "ok"
        assert len(calls) == 1

    def test_retries_on_exception_then_succeeds(self):
        calls = []

        @retry(max_attempts=3, backoff_base=0.01, exceptions=(ValueError,))
        def fn():
            calls.append(1)
            if len(calls) < 3:
                raise ValueError("transient")
            return "ok"

        result = fn()
        assert result == "ok"
        assert len(calls) == 3

    def test_raises_after_max_attempts(self):
        calls = []

        @retry(max_attempts=3, backoff_base=0.01, exceptions=(ValueError,))
        def fn():
            calls.append(1)
            raise ValueError("permanent")

        with pytest.raises(ValueError, match="permanent"):
            fn()
        assert len(calls) == 3

    def test_does_not_retry_wrong_exception(self):
        calls = []

        @retry(max_attempts=3, backoff_base=0.01, exceptions=(ValueError,))
        def fn():
            calls.append(1)
            raise TypeError("not retried")

        with pytest.raises(TypeError):
            fn()
        assert len(calls) == 1

    def test_preserves_function_name(self):
        @retry(max_attempts=2)
        def my_function():
            pass

        assert my_function.__name__ == "my_function"
