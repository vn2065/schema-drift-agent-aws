"""
download_dataset.py
Streams Amazon US Electronics reviews from HuggingFace (3.1 M records available)
and writes two local CSVs that demonstrate four canonical categories of schema drift.

  amazon_electronics_v1_baseline.csv  — 500 k rows, 15 columns (clean baseline)
  amazon_electronics_v2_drifted.csv   — same rows with four drift mutations applied

Drift mutations
───────────────
  1. ADD    sentiment_score  FLOAT   — new ML-enrichment column from a downstream service
  2. RENAME review_body → review_text — naming convention change after a team migration
  3. DROP   marketplace              — removed (single-market pivot + GDPR request)
  4. CHANGE star_rating INT → STRING  — upstream type regression ("4.0" instead of 4)
"""

import itertools
import logging
import os
from pathlib import Path

import numpy as np
import pandas as pd
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

DATA_DIR = Path(__file__).parent
SAMPLE_SIZE = int(os.getenv("SAMPLE_SIZE", "500000"))
DATASET_NAME = "amazon_us_reviews"
DATASET_CONFIG = "Electronics_v1_00"

BASELINE_PATH = DATA_DIR / "amazon_electronics_v1_baseline.csv"
DRIFTED_PATH = DATA_DIR / "amazon_electronics_v2_drifted.csv"


# ---------------------------------------------------------------------------
# Dataset loaders
# ---------------------------------------------------------------------------

def _load_huggingface(n: int) -> pd.DataFrame:
    """Stream the first n rows from the HuggingFace amazon_us_reviews dataset."""
    from datasets import load_dataset  # lazy import — keeps module importable without datasets

    log.info(
        "Streaming %s/%s — taking first %d records …",
        DATASET_NAME, DATASET_CONFIG, n,
    )
    ds = load_dataset(
        DATASET_NAME,
        DATASET_CONFIG,
        split="train",
        streaming=True,
        trust_remote_code=True,
    )
    records = list(itertools.islice(ds, n))
    df = pd.DataFrame(records)
    log.info("Loaded %d rows, columns: %s", len(df), df.columns.tolist())
    return df


def _synthetic_fallback(n: int) -> pd.DataFrame:
    """
    Generate n rows of realistic Amazon Electronics review data without any
    network dependency.  Used when HuggingFace is unavailable.
    """
    log.info("Generating %d synthetic rows (fallback) …", n)
    rng = np.random.default_rng(42)

    categories = [
        "Electronics", "Camera & Photo", "Computers",
        "Cell Phones & Accessories", "Home Audio",
        "GPS & Navigation", "Video Games", "Office Products",
    ]
    review_templates = [
        "Excellent quality and fast shipping. Highly recommended for anyone looking for a reliable device.",
        "Works as described. Good value for money. Setup was straightforward.",
        "Arrived on time and in perfect condition. Exceeds expectations.",
        "Battery life is impressive. Build quality feels premium.",
        "Easy to set up. Performance is solid for the price point.",
        "Had an issue initially but customer support resolved it quickly.",
        "Not what I expected based on the description. Returns were hassle-free.",
        "Five stars. Would buy again without hesitation.",
    ]
    dates = pd.date_range("2013-01-01", "2023-12-31", periods=n).strftime("%Y-%m-%d")

    return pd.DataFrame({
        "marketplace":       ["US"] * n,
        "customer_id":       rng.integers(10_000_000, 99_999_999, n).astype(str),
        "review_id":         [f"R{i:014d}" for i in range(n)],
        "product_id":        [f"B{i:09d}" for i in range(n)],
        "product_parent":    rng.integers(100_000_000, 999_999_999, n).astype(str),
        "product_title":     [f"Electronics Product Model {i % 50_000:05d}" for i in range(n)],
        "product_category":  rng.choice(categories, n),
        "star_rating":       rng.integers(1, 6, n),
        "helpful_votes":     rng.integers(0, 500, n),
        "total_votes":       rng.integers(0, 600, n),
        "vine":              rng.choice(["Y", "N"], n, p=[0.05, 0.95]),
        "verified_purchase": rng.choice(["Y", "N"], n, p=[0.82, 0.18]),
        "review_headline":   [f"Review #{i}: Product {i % 50_000}" for i in range(n)],
        "review_body":       [review_templates[i % len(review_templates)] for i in range(n)],
        "review_date":       dates,
    })


# ---------------------------------------------------------------------------
# Schema builders
# ---------------------------------------------------------------------------

def build_baseline(raw: pd.DataFrame) -> pd.DataFrame:
    """
    Return a clean, strongly-typed subset that represents the baseline schema (v1).
    Column order and types mirror what would land in Redshift after initial load.
    """
    wanted = [
        "marketplace", "customer_id", "review_id", "product_id",
        "product_parent", "product_title", "product_category",
        "star_rating", "helpful_votes", "total_votes",
        "vine", "verified_purchase", "review_headline",
        "review_body", "review_date",
    ]
    available = [c for c in wanted if c in raw.columns]
    df = raw[available].copy()

    for int_col in ("star_rating", "helpful_votes", "total_votes"):
        if int_col in df.columns:
            df[int_col] = pd.to_numeric(df[int_col], errors="coerce").fillna(0).astype(int)
    for str_col in ("customer_id", "product_parent"):
        if str_col in df.columns:
            df[str_col] = df[str_col].astype(str)

    return df.reset_index(drop=True)


def build_drifted(baseline: pd.DataFrame) -> pd.DataFrame:
    """
    Apply four schema drift mutations to the baseline DataFrame.

    Drift type   Column                Change
    ──────────── ───────────────────── ────────────────────────────────────────
    ADD          sentiment_score       New FLOAT from ML sentiment micro-service
    RENAME       review_body           → review_text  (naming convention update)
    DROP         marketplace           Removed  (single-market + GDPR request)
    TYPE CHANGE  star_rating           INT → VARCHAR  (upstream regression)
    """
    drifted = baseline.copy()

    # 1. ADD — ML-enriched sentiment score in [-1, 1]
    rng = np.random.default_rng(99)
    drifted["sentiment_score"] = (
        rng.uniform(-1.0, 1.0, size=len(drifted)) * 10_000
    ).round() / 10_000

    # 2. RENAME — review_body → review_text
    if "review_body" in drifted.columns:
        drifted = drifted.rename(columns={"review_body": "review_text"})

    # 3. DROP — marketplace column removed
    if "marketplace" in drifted.columns:
        drifted = drifted.drop(columns=["marketplace"])

    # 4. TYPE CHANGE — star_rating INT → STRING  (e.g. 4 becomes "4.0")
    drifted["star_rating"] = drifted["star_rating"].astype(float).astype(str)

    return drifted


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    os.makedirs(DATA_DIR, exist_ok=True)

    try:
        raw = _load_huggingface(SAMPLE_SIZE)
    except Exception as exc:
        log.warning("HuggingFace unavailable (%s). Switching to synthetic fallback.", exc)
        raw = _synthetic_fallback(SAMPLE_SIZE)

    baseline = build_baseline(raw)
    drifted = build_drifted(baseline)

    baseline.to_csv(BASELINE_PATH, index=False)
    log.info(
        "Wrote %d rows → %s  (%d columns, baseline schema)",
        len(baseline), BASELINE_PATH.name, len(baseline.columns),
    )

    drifted.to_csv(DRIFTED_PATH, index=False)
    log.info(
        "Wrote %d rows → %s  (%d columns, drifted schema)",
        len(drifted), DRIFTED_PATH.name, len(drifted.columns),
    )

    _print_drift_summary(baseline, drifted)


def _print_drift_summary(baseline: pd.DataFrame, drifted: pd.DataFrame) -> None:
    b_cols = set(baseline.columns)
    d_cols = set(drifted.columns)
    print("\n" + "=" * 62)
    print("SCHEMA DRIFT SUMMARY")
    print("=" * 62)
    print(f"  Rows       : baseline={len(baseline):>10,}   drifted={len(drifted):>10,}")
    print(f"  Columns    : baseline={len(b_cols):>3}           drifted={len(d_cols):>3}")
    print(f"  Added      : {sorted(d_cols - b_cols)}")
    print(f"  Dropped    : {sorted(b_cols - d_cols)}")
    print(f"  Renamed    : review_body → review_text")
    print(f"  Type change: star_rating  int → string")
    print("=" * 62)


if __name__ == "__main__":
    main()
