"""Pure-logic tests for airflow/dags/common.py.

Run with: cd airflow/dags && python -m pytest tests/
Kept dependency-free so contributors don't need airflow installed locally.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import is_transient_reason  # noqa: E402


def test_transient_reasons_classified():
    assert is_transient_reason("retryable: kafka send failure")
    assert is_transient_reason("DependencyUnavailable: postgres timeout")
    assert is_transient_reason("ECONNRESET on broker")


def test_permanent_reasons_not_classified():
    assert not is_transient_reason("permanent: schema invalid")
    assert not is_transient_reason("NonRetryableProcessingError: bad event_type")
    assert not is_transient_reason("")
