"""
Data Quality Framework
========================

A lightweight, Great Expectations-inspired data quality framework tailored for
the Medallion architecture.  Supports:

* **Completeness** -- non-null ratio for a column
* **Uniqueness** -- unique-value ratio for a column
* **Validity** -- value-range, regex, and custom-predicate checks
* **Consistency** -- cross-column referential checks
* **Freshness** -- data recency relative to a timestamp column

Each check produces a pass/fail result and contributes to an overall quality
score.  Rows that fail critical checks are quarantined into a separate
DataFrame so the pipeline can continue with clean data.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

import pandas as pd

logger = logging.getLogger(__name__)


# ------------------------------------------------------------------
# Result types
# ------------------------------------------------------------------


@dataclass
class CheckResult:
    """Result of a single quality check."""

    check_type: str
    column: str | None
    description: str
    passed: bool
    actual_value: float
    threshold: float
    failed_row_indices: list[int] = field(default_factory=list)

    @property
    def detail(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        return (
            f"[{status}] {self.check_type} on {self.column or 'N/A'}: "
            f"actual={self.actual_value:.4f} threshold={self.threshold:.4f}"
        )


@dataclass
class QualityReport:
    """Aggregated quality report for a DataFrame."""

    results: list[CheckResult]
    score: float
    passed: bool
    total_checks: int
    passed_checks: int
    failed_checks: int
    quarantined_count: int
    quarantined_df: pd.DataFrame | None = None

    def summary(self) -> str:
        """Return a human-readable summary string."""
        lines = [
            f"Quality Score: {self.score:.4f}",
            f"Total Checks: {self.total_checks}",
            f"Passed: {self.passed_checks}  Failed: {self.failed_checks}",
            f"Quarantined Rows: {self.quarantined_count}",
            "",
        ]
        for r in self.results:
            lines.append(f"  {r.detail}")
        return "\n".join(lines)


# ------------------------------------------------------------------
# Main checker class
# ------------------------------------------------------------------


class DataQualityChecker:
    """Run composable quality checks on DataFrames.

    Usage::

        checker = DataQualityChecker()
        report = checker.run_checks(df, checks=[
            {"type": "completeness", "column": "email", "threshold": 0.99},
            {"type": "uniqueness", "column": "id", "threshold": 1.0},
            {"type": "validity", "column": "age", "rule": "range", "min": 0, "max": 150},
        ])
    """

    # Registry of built-in check handlers
    _HANDLERS: dict[str, Callable[..., CheckResult]] = {}

    def __init__(self) -> None:
        self._custom_handlers: dict[str, Callable[..., CheckResult]] = {}

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def run_checks(
        self,
        df: pd.DataFrame,
        checks: list[dict[str, Any]],
        *,
        quarantine_on_fail: bool = True,
    ) -> QualityReport:
        """Execute a list of quality checks against a DataFrame.

        Parameters
        ----------
        df : pd.DataFrame
            Data to validate.
        checks : list[dict]
            Check definitions.  Each dict must include a ``"type"`` key.
        quarantine_on_fail : bool
            If ``True``, rows that fail any check are separated into a
            quarantine DataFrame.

        Returns
        -------
        QualityReport
        """
        results: list[CheckResult] = []
        all_failed_indices: set[int] = set()

        for check_def in checks:
            check_type = check_def["type"]
            handler = self._resolve_handler(check_type)
            if handler is None:
                logger.warning("Unknown check type %r, skipping", check_type)
                continue
            result = handler(df, **{k: v for k, v in check_def.items() if k != "type"})
            results.append(result)
            if not result.passed:
                all_failed_indices.update(result.failed_row_indices)
                logger.warning("Check FAILED: %s", result.detail)
            else:
                logger.debug("Check PASSED: %s", result.detail)

        passed_checks = sum(1 for r in results if r.passed)
        total_checks = len(results)
        score = passed_checks / total_checks if total_checks > 0 else 1.0

        quarantined_df: pd.DataFrame | None = None
        quarantined_count = 0
        if quarantine_on_fail and all_failed_indices:
            quarantined_df = df.loc[list(all_failed_indices)].copy()
            quarantined_count = len(quarantined_df)

        report = QualityReport(
            results=results,
            score=score,
            passed=score >= 1.0,
            total_checks=total_checks,
            passed_checks=passed_checks,
            failed_checks=total_checks - passed_checks,
            quarantined_count=quarantined_count,
            quarantined_df=quarantined_df,
        )
        logger.info("Quality report: score=%.4f passed=%d/%d", score, passed_checks, total_checks)
        return report

    def register_custom_check(
        self,
        name: str,
        handler: Callable[..., CheckResult],
    ) -> None:
        """Register a custom check handler.

        Parameters
        ----------
        name : str
            Check type name used in check definitions.
        handler : callable
            Function with signature ``(df, **kwargs) -> CheckResult``.
        """
        self._custom_handlers[name] = handler
        logger.info("Registered custom check: %s", name)

    def get_clean_dataframe(
        self,
        df: pd.DataFrame,
        report: QualityReport,
    ) -> pd.DataFrame:
        """Return the DataFrame with quarantined rows removed.

        Parameters
        ----------
        df : pd.DataFrame
            Original DataFrame.
        report : QualityReport
            Report from a previous ``run_checks`` call.

        Returns
        -------
        pd.DataFrame
            Clean DataFrame with failed rows removed.
        """
        if report.quarantined_df is None or report.quarantined_df.empty:
            return df

        quarantined_idx = set(report.quarantined_df.index)
        return df.loc[~df.index.isin(quarantined_idx)].reset_index(drop=True)

    # ------------------------------------------------------------------
    # Handler resolution
    # ------------------------------------------------------------------

    def _resolve_handler(self, check_type: str) -> Callable[..., CheckResult] | None:
        """Look up a handler by check type, preferring custom over built-in."""
        if check_type in self._custom_handlers:
            return self._custom_handlers[check_type]
        return self._HANDLERS.get(check_type)

    # ------------------------------------------------------------------
    # Built-in checks
    # ------------------------------------------------------------------

    @staticmethod
    def _check_completeness(
        df: pd.DataFrame,
        column: str,
        threshold: float = 0.95,
        **_kwargs: Any,
    ) -> CheckResult:
        """Check that the non-null ratio of a column meets the threshold."""
        total = len(df)
        if total == 0:
            return CheckResult(
                check_type="completeness",
                column=column,
                description=f"Non-null ratio for {column}",
                passed=True,
                actual_value=1.0,
                threshold=threshold,
            )
        non_null = df[column].notna().sum()
        ratio = non_null / total
        failed = df.index[df[column].isna()].tolist()
        return CheckResult(
            check_type="completeness",
            column=column,
            description=f"Non-null ratio for {column}",
            passed=ratio >= threshold,
            actual_value=ratio,
            threshold=threshold,
            failed_row_indices=failed,
        )

    @staticmethod
    def _check_uniqueness(
        df: pd.DataFrame,
        column: str,
        threshold: float = 1.0,
        **_kwargs: Any,
    ) -> CheckResult:
        """Check that the uniqueness ratio of a column meets the threshold."""
        total = len(df)
        if total == 0:
            return CheckResult(
                check_type="uniqueness",
                column=column,
                description=f"Uniqueness ratio for {column}",
                passed=True,
                actual_value=1.0,
                threshold=threshold,
            )
        unique_count = df[column].nunique()
        ratio = unique_count / total
        duplicated_mask = df[column].duplicated(keep=False)
        failed = df.index[duplicated_mask].tolist()
        return CheckResult(
            check_type="uniqueness",
            column=column,
            description=f"Uniqueness ratio for {column}",
            passed=ratio >= threshold,
            actual_value=ratio,
            threshold=threshold,
            failed_row_indices=failed,
        )

    @staticmethod
    def _check_validity(
        df: pd.DataFrame,
        column: str,
        rule: str,
        threshold: float = 1.0,
        **kwargs: Any,
    ) -> CheckResult:
        """Check value validity based on a rule.

        Supported rules:

        * ``"positive"`` -- values must be > 0
        * ``"non_negative"`` -- values must be >= 0
        * ``"range"`` -- values must be between ``min`` and ``max`` (inclusive)
        * ``"regex"`` -- string values must match the ``pattern``
        * ``"in_set"`` -- values must be in the ``allowed`` list
        """
        total = len(df)
        if total == 0:
            return CheckResult(
                check_type="validity",
                column=column,
                description=f"Validity ({rule}) for {column}",
                passed=True,
                actual_value=1.0,
                threshold=threshold,
            )

        if rule == "positive":
            valid_mask = df[column] > 0
        elif rule == "non_negative":
            valid_mask = df[column] >= 0
        elif rule == "range":
            min_val = kwargs.get("min", float("-inf"))
            max_val = kwargs.get("max", float("inf"))
            valid_mask = df[column].between(min_val, max_val)
        elif rule == "regex":
            pattern = kwargs["pattern"]
            valid_mask = df[column].astype(str).str.match(pattern, na=False)
        elif rule == "in_set":
            allowed = kwargs["allowed"]
            valid_mask = df[column].isin(allowed)
        else:
            logger.warning("Unknown validity rule %r", rule)
            valid_mask = pd.Series([True] * total, index=df.index)

        valid_count = valid_mask.sum()
        ratio = valid_count / total
        failed = df.index[~valid_mask].tolist()

        return CheckResult(
            check_type="validity",
            column=column,
            description=f"Validity ({rule}) for {column}",
            passed=ratio >= threshold,
            actual_value=ratio,
            threshold=threshold,
            failed_row_indices=failed,
        )

    @staticmethod
    def _check_consistency(
        df: pd.DataFrame,
        column: str,
        reference_column: str,
        rule: str = "equal",
        threshold: float = 1.0,
        **_kwargs: Any,
    ) -> CheckResult:
        """Check cross-column consistency.

        Supported rules:

        * ``"equal"`` -- values in ``column`` must equal ``reference_column``
        * ``"greater_than"`` -- ``column`` > ``reference_column``
        * ``"less_than"`` -- ``column`` < ``reference_column``
        """
        total = len(df)
        if total == 0:
            return CheckResult(
                check_type="consistency",
                column=column,
                description=f"Consistency ({rule}) {column} vs {reference_column}",
                passed=True,
                actual_value=1.0,
                threshold=threshold,
            )

        if rule == "equal":
            valid_mask = df[column] == df[reference_column]
        elif rule == "greater_than":
            valid_mask = df[column] > df[reference_column]
        elif rule == "less_than":
            valid_mask = df[column] < df[reference_column]
        else:
            valid_mask = pd.Series([True] * total, index=df.index)

        ratio = valid_mask.sum() / total
        failed = df.index[~valid_mask].tolist()

        return CheckResult(
            check_type="consistency",
            column=column,
            description=f"Consistency ({rule}) {column} vs {reference_column}",
            passed=ratio >= threshold,
            actual_value=ratio,
            threshold=threshold,
            failed_row_indices=failed,
        )

    @staticmethod
    def _check_freshness(
        df: pd.DataFrame,
        column: str,
        max_age_hours: int = 24,
        threshold: float = 1.0,
        **_kwargs: Any,
    ) -> CheckResult:
        """Check that data is recent enough.

        Verifies that the maximum value in a timestamp column is within
        ``max_age_hours`` of the current time.
        """
        now = datetime.now(timezone.utc)
        timestamps = pd.to_datetime(df[column], utc=True)
        max_ts = timestamps.max()
        age = now - max_ts
        max_age = timedelta(hours=max_age_hours)
        is_fresh = age <= max_age
        freshness_ratio = 1.0 if is_fresh else 0.0

        return CheckResult(
            check_type="freshness",
            column=column,
            description=f"Data freshness for {column} (max age {max_age_hours}h)",
            passed=freshness_ratio >= threshold,
            actual_value=freshness_ratio,
            threshold=threshold,
        )


# Register built-in handlers
DataQualityChecker._HANDLERS = {
    "completeness": DataQualityChecker._check_completeness,
    "uniqueness": DataQualityChecker._check_uniqueness,
    "validity": DataQualityChecker._check_validity,
    "consistency": DataQualityChecker._check_consistency,
    "freshness": DataQualityChecker._check_freshness,
}
