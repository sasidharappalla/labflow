"""Shared helpers for LabFlow DAGs.

Kept intentionally small. Anything that needs to live closer to the running services
should call the LabFlow API; anything that needs raw SQL hits Postgres directly via
PostgresHook. Airflow does not duplicate any business logic — it orchestrates calls.
"""
from __future__ import annotations

import os
from typing import Any

import requests

API_URL = os.environ.get("LABFLOW_API_URL", "http://host.docker.internal:3000")
DB_DSN = os.environ.get(
    "LABFLOW_DB_DSN",
    "postgresql://labflow:labflow@labflow-postgres:5432/labflow",
)

DEFAULT_TIMEOUT_SECONDS = 10

# Reasons we consider safe to auto-replay. Anything else needs operator review.
TRANSIENT_REASON_FRAGMENTS = (
    "retryable",
    "DependencyUnavailable",
    "timeout",
    "ECONNRESET",
    "Kafka send failure",
)


def api_get(path: str, **kwargs: Any) -> Any:
    resp = requests.get(f"{API_URL}{path}", timeout=DEFAULT_TIMEOUT_SECONDS, **kwargs)
    resp.raise_for_status()
    return resp.json()


def api_post(path: str, **kwargs: Any) -> Any:
    resp = requests.post(f"{API_URL}{path}", timeout=DEFAULT_TIMEOUT_SECONDS, **kwargs)
    resp.raise_for_status()
    return resp.json() if resp.content else {}


def is_transient_reason(reason: str) -> bool:
    if not reason:
        return False
    lowered = reason.lower()
    return any(frag.lower() in lowered for frag in TRANSIENT_REASON_FRAGMENTS)
