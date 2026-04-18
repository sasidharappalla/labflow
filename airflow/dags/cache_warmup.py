"""Periodic cache warm-up for hot experiment summaries.

Picks experiments that received events recently and calls
GET /api/v1/experiments/:id/summary on each. The endpoint repopulates Redis on
cache miss, so this is enough to keep the working set warm without giving the
DAG any direct knowledge of the cache.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from common import api_get

CONN_ID = os.environ.get("LABFLOW_PG_CONN_ID", "labflow_pg")

RECENT_SQL = """
SELECT experiment_id
FROM raw_events
WHERE received_at >= NOW() - INTERVAL '%s minutes'
GROUP BY experiment_id
ORDER BY MAX(received_at) DESC
LIMIT %s;
"""


@dag(
    dag_id="cache_warmup",
    description="Warm Redis summary cache for recently-active experiments",
    schedule="*/30 * * * *",  # every 30 min
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["labflow", "ops", "cache"],
)
def cache_warmup():
    @task
    def find_hot_experiments(window_minutes: int = 60, limit: int = 200) -> list[str]:
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        rows = hook.get_records(RECENT_SQL % (window_minutes, limit))
        ids = [r[0] for r in rows]
        print(f"hot experiments: {len(ids)}")
        return ids

    @task
    def warm(ids: list[str]) -> dict:
        ok, miss = 0, 0
        for exp_id in ids:
            try:
                api_get(f"/api/v1/experiments/{exp_id}/summary")
                ok += 1
            except Exception as exc:  # noqa: BLE001
                miss += 1
                print(f"warm {exp_id} failed: {exc}")
        print(f"warmed ok={ok} miss={miss}")
        return {"warmed": ok, "missed": miss}

    warm(find_hot_experiments())


cache_warmup()
