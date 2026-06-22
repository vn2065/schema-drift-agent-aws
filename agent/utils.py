"""
agent/utils.py
Shared utilities: retry, type normalization, column rename similarity.
"""

import functools
import logging
import random
import time
from typing import Callable, Tuple, Type

log = logging.getLogger(__name__)


# ── Retry decorator ──────────────────────────────────────────────────────────

def retry(
    max_attempts: int = 3,
    backoff_base: float = 1.5,
    jitter: float = 0.3,
    exceptions: Tuple[Type[Exception], ...] = (Exception,),
) -> Callable:
    """
    Exponential backoff + jitter retry decorator.

    Usage:
        @retry(max_attempts=3, exceptions=(psycopg2.OperationalError, ClientError))
        def _get_conn(): ...
    """
    def decorator(fn: Callable) -> Callable:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            for attempt in range(1, max_attempts + 1):
                try:
                    return fn(*args, **kwargs)
                except exceptions as exc:
                    if attempt == max_attempts:
                        raise
                    wait = backoff_base ** (attempt - 1) + random.uniform(0, jitter)
                    log.warning(
                        "[retry] %s attempt %d/%d failed: %s — retrying in %.2fs",
                        fn.__name__, attempt, max_attempts, exc, wait,
                    )
                    time.sleep(wait)
        return wrapper
    return decorator


# ── Type normalization ────────────────────────────────────────────────────────
#
# Redshift and Parquet represent the same semantic type with different strings.
# Without normalization, compare_schemas() raises false-positive drift:
#
#   Redshift stores "character varying" for VARCHAR → compare vs Parquet "string"
#   Redshift stores "integer"           for INT     → compare vs Parquet "int32"
#   Redshift stores "double precision"  for FLOAT8  → compare vs Parquet "float64"
#
# Canonical form collapses all aliases to a single string per type family.

_TYPE_CANONICAL: dict[str, str] = {
    # Integer family
    "int":                          "integer",
    "int2":                         "smallint",
    "int4":                         "integer",
    "int8":                         "bigint",
    "int16":                        "smallint",
    "int32":                        "integer",
    "int64":                        "bigint",
    "integer":                      "integer",
    "smallint":                     "smallint",
    "bigint":                       "bigint",
    "uint8":                        "integer",
    "uint16":                       "integer",
    "uint32":                       "bigint",
    # Float family
    "float":                        "double precision",
    "float4":                       "real",
    "float32":                      "real",
    "float8":                       "double precision",
    "float64":                      "double precision",
    "real":                         "real",
    "double":                       "double precision",
    "double precision":             "double precision",
    "numeric":                      "double precision",
    "decimal":                      "double precision",
    # Boolean
    "bool":                         "boolean",
    "boolean":                      "boolean",
    # String family — all map to varchar; length qualifiers stripped separately
    "text":                         "varchar",
    "string":                       "varchar",
    "utf8":                         "varchar",
    "large_string":                 "varchar",
    "large_utf8":                   "varchar",
    "character varying":            "varchar",
    "varchar":                      "varchar",
    "char":                         "char",
    "character":                    "char",
    "bpchar":                       "char",
    # Date / time
    "date":                         "date",
    "date32[day]":                  "date",
    "date64[ms]":                   "date",
    "timestamp":                    "timestamp",
    "timestamp without time zone":  "timestamp",
    "timestamptz":                  "timestamptz",
    "timestamp with time zone":     "timestamptz",
}


def normalize_type(type_str: str) -> str:
    """
    Normalize a Redshift or Parquet type string to a canonical family name.

    Strips length/precision qualifiers and timestamp suffixes so semantically
    equivalent types compare as equal.

    Examples:
        normalize_type("character varying(256)")  → "varchar"
        normalize_type("timestamp[us, utc]")      → "timestamp"
        normalize_type("int32")                   → "integer"
        normalize_type("DOUBLE PRECISION")        → "double precision"
    """
    if not type_str:
        return ""
    t = type_str.lower().strip()

    # Strip length/precision qualifiers: character varying(256) → character varying
    if "(" in t:
        t = t[: t.index("(")].strip()

    # Strip timestamp timezone/precision suffix: timestamp[us, utc] → timestamp
    if t.startswith("timestamp["):
        t = "timestamp"

    return _TYPE_CANONICAL.get(t, t)


# ── Column rename similarity ──────────────────────────────────────────────────
#
# The original _names_similar() used a 4-char substring match.  This produced
# false positives: "review_body" and "review_headline" both contain "revi",
# so a DROP of review_body + ADD of review_headline was mis-classified as a
# rename (MEDIUM) instead of a breaking drop+add (HIGH).
#
# Levenshtein ratio (1 - edit_distance / max_length) is more accurate:
#   review_body ↔ review_text      → 0.73  ✓ rename
#   review_body ↔ review_headline  → 0.54  ✗ not a rename (correctly rejected)
#   star_rating ↔ sentiment_score  → 0.29  ✗ not a rename (correctly rejected)
#
# Threshold of 0.60 balances recall and precision on typical column name pairs.

RENAME_SIMILARITY_THRESHOLD = 0.60


def _levenshtein_distance(a: str, b: str) -> int:
    if len(a) < len(b):
        return _levenshtein_distance(b, a)
    if len(b) == 0:
        return len(a)
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a):
        curr = [i + 1]
        for j, cb in enumerate(b):
            curr.append(min(prev[j + 1] + 1, curr[j] + 1, prev[j] + (ca != cb)))
        prev = curr
    return prev[-1]


def column_similarity(a: str, b: str) -> float:
    """
    Normalised similarity [0.0, 1.0] between two column names.
    Returns 1.0 for identical names, 0.0 for completely different names.
    """
    a, b = a.lower(), b.lower()
    if a == b:
        return 1.0
    max_len = max(len(a), len(b))
    if max_len == 0:
        return 1.0
    return 1.0 - _levenshtein_distance(a, b) / max_len


def columns_are_likely_rename(dropped: str, added: str) -> bool:
    """Return True if a dropped + added column pair looks like a rename."""
    return column_similarity(dropped, added) >= RENAME_SIMILARITY_THRESHOLD
