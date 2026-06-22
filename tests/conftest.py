"""
tests/conftest.py
Shared pytest fixtures.
"""

import json
import pytest


# ── Schema fixtures ──────────────────────────────────────────────────────────

@pytest.fixture
def baseline_schema():
    """v1 production schema — mirrors what load_to_redshift.py creates."""
    return {
        "marketplace":        {"type": "character varying", "max_length": 10},
        "customer_id":        {"type": "character varying", "max_length": 20},
        "review_id":          {"type": "character varying", "max_length": 30},
        "product_id":         {"type": "character varying", "max_length": 20},
        "product_parent":     {"type": "character varying", "max_length": 20},
        "product_title":      {"type": "character varying", "max_length": 1000},
        "product_category":   {"type": "character varying", "max_length": 100},
        "star_rating":        {"type": "integer",           "max_length": None},
        "helpful_votes":      {"type": "integer",           "max_length": None},
        "total_votes":        {"type": "integer",           "max_length": None},
        "vine":               {"type": "character",         "max_length": 1},
        "verified_purchase":  {"type": "character",         "max_length": 1},
        "review_headline":    {"type": "character varying", "max_length": 500},
        "review_body":        {"type": "character varying", "max_length": 65535},
        "review_date":        {"type": "date",              "max_length": None},
    }


@pytest.fixture
def baseline_json(baseline_schema):
    return json.dumps(baseline_schema)


@pytest.fixture
def incoming_schema_v2():
    """v2 drifted schema — all four drift types present."""
    return {
        # ADD: new sentiment_score column
        "sentiment_score":    {"type": "double",            "nullable": True},
        # RENAME: review_body → review_text
        "review_text":        {"type": "string",            "nullable": True},
        # All unchanged columns (marketplace DROPPED, star_rating TYPE changed)
        "customer_id":        {"type": "string",            "nullable": True},
        "review_id":          {"type": "string",            "nullable": False},
        "product_id":         {"type": "string",            "nullable": True},
        "product_parent":     {"type": "string",            "nullable": True},
        "product_title":      {"type": "string",            "nullable": True},
        "product_category":   {"type": "string",            "nullable": True},
        # TYPE CHANGE: star_rating int → string (upstream regression)
        "star_rating":        {"type": "string",            "nullable": True},
        "helpful_votes":      {"type": "int32",             "nullable": True},
        "total_votes":        {"type": "int32",             "nullable": True},
        "vine":               {"type": "string",            "nullable": True},
        "verified_purchase":  {"type": "string",            "nullable": True},
        "review_headline":    {"type": "string",            "nullable": True},
        "review_date":        {"type": "date32[day]",       "nullable": True},
    }


@pytest.fixture
def incoming_json_v2(incoming_schema_v2):
    return json.dumps(incoming_schema_v2)


@pytest.fixture
def incoming_schema_additive_only(baseline_schema):
    """Schema with only a new column added — should route to Tier 2."""
    schema = dict(baseline_schema)
    schema["sentiment_score"] = {"type": "double", "nullable": True}
    return schema


@pytest.fixture
def incoming_json_additive(incoming_schema_additive_only):
    return json.dumps(incoming_schema_additive_only)


@pytest.fixture
def incoming_schema_identical(baseline_schema):
    return dict(baseline_schema)
