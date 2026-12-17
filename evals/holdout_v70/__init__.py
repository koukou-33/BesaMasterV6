"""BesaMaster v7.0-Lean Phase 0 Frozen 30-Case Holdout Benchmark Package.

Strict isolation rule:
- Zero imports from `evals/` into `src/`.
- Self-contained synthetic dataset fixtures, independent DuckDB Reference Oracles,
  and 4-pillar objective scoring for OM-01~20 and BT-01~10.
"""

from .cases import (
    CaseEvalResult,
    ExpectedMetric,
    HOLDOUT_CASES,
    HoldoutCase,
    OracleResult,
    PillarScores,
    get_holdout_cases,
    make_mock_perfect_response,
    make_mock_sabotaged_response,
    score_case_result,
)
from .datasets import (
    DATASET_SCHEMA_VERSION,
    DATASET_SPECS,
    DatasetBundle,
    DatasetSpec,
    HOLDOUT_SEED,
    ensure_holdout_csvs,
    ingest_holdout_datasets,
)

__all__ = [
    "CaseEvalResult",
    "DATASET_SCHEMA_VERSION",
    "DATASET_SPECS",
    "DatasetBundle",
    "DatasetSpec",
    "ExpectedMetric",
    "HOLDOUT_CASES",
    "HOLDOUT_SEED",
    "HoldoutCase",
    "OracleResult",
    "PillarScores",
    "ensure_holdout_csvs",
    "get_holdout_cases",
    "ingest_holdout_datasets",
    "make_mock_perfect_response",
    "make_mock_sabotaged_response",
    "score_case_result",
]
