"""
Tests for the Data Quality Framework
=======================================
"""

from __future__ import annotations

import pandas as pd
import pytest

from src.quality.checks import CheckResult, DataQualityChecker, QualityReport


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def checker() -> DataQualityChecker:
    """Return a fresh DataQualityChecker instance."""
    return DataQualityChecker()


@pytest.fixture()
def sample_df() -> pd.DataFrame:
    """Return a sample DataFrame for testing."""
    return pd.DataFrame(
        {
            "id": [1, 2, 3, 4, 5],
            "name": ["Alice", "Bob", "Charlie", None, "Eve"],
            "amount": [100.0, -50.0, 200.0, 150.0, 0.0],
            "category": ["A", "B", "A", "C", "B"],
            "email": [
                "alice@test.com",
                "bob@test.com",
                "charlie@test.com",
                "invalid",
                "eve@test.com",
            ],
            "start_date": [10, 20, 30, 40, 50],
            "end_date": [15, 18, 35, 45, 55],
        }
    )


@pytest.fixture()
def duplicate_df() -> pd.DataFrame:
    """Return a DataFrame with duplicate IDs."""
    return pd.DataFrame(
        {
            "id": [1, 2, 2, 3, 3],
            "value": [10, 20, 30, 40, 50],
        }
    )


# ---------------------------------------------------------------------------
# Tests -- Completeness
# ---------------------------------------------------------------------------


class TestCompleteness:
    """Tests for completeness checks."""

    def test_fully_complete_column(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "completeness", "column": "id", "threshold": 1.0},
        ])
        assert report.score == 1.0
        assert report.results[0].passed is True

    def test_incomplete_column(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "completeness", "column": "name", "threshold": 1.0},
        ])
        assert report.score == 0.0
        assert report.results[0].passed is False
        assert report.results[0].actual_value == 0.8  # 4/5

    def test_completeness_with_lower_threshold(
        self, checker: DataQualityChecker, sample_df: pd.DataFrame
    ) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "completeness", "column": "name", "threshold": 0.75},
        ])
        assert report.results[0].passed is True

    def test_completeness_captures_failed_indices(
        self, checker: DataQualityChecker, sample_df: pd.DataFrame
    ) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "completeness", "column": "name", "threshold": 1.0},
        ])
        assert 3 in report.results[0].failed_row_indices  # index 3 is None

    def test_empty_dataframe(self, checker: DataQualityChecker) -> None:
        empty = pd.DataFrame({"col": pd.Series(dtype="float64")})
        report = checker.run_checks(empty, [
            {"type": "completeness", "column": "col", "threshold": 1.0},
        ])
        assert report.results[0].passed is True


# ---------------------------------------------------------------------------
# Tests -- Uniqueness
# ---------------------------------------------------------------------------


class TestUniqueness:
    """Tests for uniqueness checks."""

    def test_unique_column(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "uniqueness", "column": "id", "threshold": 1.0},
        ])
        assert report.results[0].passed is True

    def test_non_unique_column(
        self, checker: DataQualityChecker, duplicate_df: pd.DataFrame
    ) -> None:
        report = checker.run_checks(duplicate_df, [
            {"type": "uniqueness", "column": "id", "threshold": 1.0},
        ])
        assert report.results[0].passed is False
        # 3 unique out of 5 = 0.6
        assert report.results[0].actual_value == pytest.approx(0.6)

    def test_uniqueness_failed_indices(
        self, checker: DataQualityChecker, duplicate_df: pd.DataFrame
    ) -> None:
        report = checker.run_checks(duplicate_df, [
            {"type": "uniqueness", "column": "id", "threshold": 1.0},
        ])
        # Indices 1, 2, 3, 4 are involved in duplicates
        failed = set(report.results[0].failed_row_indices)
        assert {1, 2, 3, 4}.issubset(failed)


# ---------------------------------------------------------------------------
# Tests -- Validity
# ---------------------------------------------------------------------------


class TestValidity:
    """Tests for validity checks."""

    def test_positive_rule_fails(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "validity", "column": "amount", "rule": "positive", "threshold": 1.0},
        ])
        # -50 and 0 fail "positive" (> 0)
        assert report.results[0].passed is False
        assert report.results[0].actual_value == pytest.approx(0.6)

    def test_non_negative_rule(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "validity", "column": "amount", "rule": "non_negative", "threshold": 1.0},
        ])
        # Only -50 fails non_negative
        assert report.results[0].actual_value == pytest.approx(0.8)

    def test_range_rule(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "validity", "column": "amount", "rule": "range", "min": 0, "max": 200, "threshold": 1.0},
        ])
        # -50 is out of range
        assert report.results[0].actual_value == pytest.approx(0.8)

    def test_regex_rule(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "validity", "column": "email", "rule": "regex", "pattern": r"^[\w.]+@[\w]+\.\w+$", "threshold": 1.0},
        ])
        # "invalid" doesn't match
        assert report.results[0].passed is False

    def test_in_set_rule(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "validity", "column": "category", "rule": "in_set", "allowed": ["A", "B"], "threshold": 1.0},
        ])
        # "C" is not in the allowed set
        assert report.results[0].passed is False
        assert report.results[0].actual_value == pytest.approx(0.8)


# ---------------------------------------------------------------------------
# Tests -- Consistency
# ---------------------------------------------------------------------------


class TestConsistency:
    """Tests for cross-column consistency checks."""

    def test_greater_than_passes(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {
                "type": "consistency",
                "column": "end_date",
                "reference_column": "start_date",
                "rule": "greater_than",
                "threshold": 0.8,
            },
        ])
        # end_date > start_date for rows 0(15>10), 2(35>30), 3(45>40), 4(55>50)
        # but NOT row 1 (18 < 20 is false -- wait, 18 < 20, so end < start)
        # Actually 18 > 20 is False. So 4/5 pass = 0.8
        assert report.results[0].passed is True

    def test_equal_rule(self, checker: DataQualityChecker) -> None:
        df = pd.DataFrame({"a": [1, 2, 3], "b": [1, 2, 99]})
        report = checker.run_checks(df, [
            {
                "type": "consistency",
                "column": "a",
                "reference_column": "b",
                "rule": "equal",
                "threshold": 1.0,
            },
        ])
        assert report.results[0].passed is False
        assert report.results[0].actual_value == pytest.approx(2 / 3)


# ---------------------------------------------------------------------------
# Tests -- Quality Report
# ---------------------------------------------------------------------------


class TestQualityReport:
    """Tests for the aggregated quality report."""

    def test_overall_score(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "completeness", "column": "id", "threshold": 1.0},      # pass
            {"type": "completeness", "column": "name", "threshold": 1.0},    # fail
            {"type": "uniqueness", "column": "id", "threshold": 1.0},        # pass
        ])
        assert report.total_checks == 3
        assert report.passed_checks == 2
        assert report.failed_checks == 1
        assert report.score == pytest.approx(2 / 3)

    def test_quarantine(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "completeness", "column": "name", "threshold": 1.0},
        ])
        assert report.quarantined_count == 1
        assert report.quarantined_df is not None
        assert len(report.quarantined_df) == 1

    def test_get_clean_dataframe(
        self, checker: DataQualityChecker, sample_df: pd.DataFrame
    ) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "completeness", "column": "name", "threshold": 1.0},
        ])
        clean = checker.get_clean_dataframe(sample_df, report)
        assert len(clean) == 4  # 5 - 1 quarantined
        assert clean["name"].isna().sum() == 0

    def test_summary_string(self, checker: DataQualityChecker, sample_df: pd.DataFrame) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "completeness", "column": "id", "threshold": 1.0},
        ])
        summary = report.summary()
        assert "Quality Score" in summary
        assert "PASS" in summary


# ---------------------------------------------------------------------------
# Tests -- Custom Checks
# ---------------------------------------------------------------------------


class TestCustomChecks:
    """Tests for registering and running custom check handlers."""

    def test_register_and_run_custom_check(
        self, checker: DataQualityChecker, sample_df: pd.DataFrame
    ) -> None:
        def check_row_count(df: pd.DataFrame, min_rows: int = 1, **_: object) -> CheckResult:
            actual = len(df)
            return CheckResult(
                check_type="row_count",
                column=None,
                description=f"Row count >= {min_rows}",
                passed=actual >= min_rows,
                actual_value=float(actual),
                threshold=float(min_rows),
            )

        checker.register_custom_check("row_count", check_row_count)
        report = checker.run_checks(sample_df, [
            {"type": "row_count", "min_rows": 3},
        ])
        assert report.results[0].passed is True

    def test_unknown_check_type_skipped(
        self, checker: DataQualityChecker, sample_df: pd.DataFrame
    ) -> None:
        report = checker.run_checks(sample_df, [
            {"type": "nonexistent_check", "column": "id"},
        ])
        assert report.total_checks == 0
        assert report.score == 1.0
