"""Nightly reconciliation of experiment_summaries against processed_events.

Postgres is the source of truth (ADR-002), and the processor maintains
experiment_summaries incrementally inside the same transaction that writes
processed_events. In theory they cannot drift; in practice we want a periodic
audit that proves it. This DAG recomputes counts from the canonical table and
reports any experiment whose summary disagrees.

It does NOT auto-correct. A drift row is a bug to investigate, not a number to
silently overwrite.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

import os

CONN_ID = os.environ.get("LABFLOW_PG_CONN_ID", "labflow_pg")

RECON_SQL = """
WITH agg AS (
  SELECT
    experiment_id,
    COUNT(*)                                                            AS total_events,
    COUNT(*) FILTER (WHERE event_type = 'METRIC_CAPTURED')              AS metric_count,
    COUNT(*) FILTER (WHERE event_type = 'ANOMALY_DETECTED')             AS anomaly_count,
    MAX(processed_at)                                                   AS last_processed_at
  FROM processed_events
  GROUP BY experiment_id
)
SELECT
  agg.experiment_id,
  agg.total_events       AS expected_total,
  s.total_events         AS recorded_total,
  agg.metric_count       AS expected_metrics,
  s.metric_count         AS recorded_metrics,
  agg.anomaly_count      AS expected_anomalies,
  s.anomaly_count        AS recorded_anomalies
FROM agg
LEFT JOIN experiment_summaries s ON s.experiment_id = agg.experiment_id
WHERE s.experiment_id IS NULL
   OR s.total_events  <> agg.total_events
   OR s.metric_count  <> agg.metric_count
   OR s.anomaly_count <> agg.anomaly_count;
"""


@dag(
    dag_id="summary_reconciliation",
    description="Nightly drift check: experiment_summaries vs processed_events",
    schedule="30 2 * * *",  # 02:30 UTC nightly
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["labflow", "ops", "reconciliation"],
)
def summary_reconciliation():
    @task
    def find_drift() -> list[dict]:
        hook = PostgresHook(
            postgres_conn_id=CONN_ID,
            connection=None,  # Airflow will resolve from env or connection store
        ) if False else PostgresHook(postgres_conn_id=CONN_ID)
        records = hook.get_records(RECON_SQL)
        rows = [
            {
                "experiment_id": r[0],
                "expected_total": r[1],
                "recorded_total": r[2],
                "expected_metrics": r[3],
                "recorded_metrics": r[4],
                "expected_anomalies": r[5],
                "recorded_anomalies": r[6],
            }
            for r in records
        ]
        return rows

    @task
    def report(rows: list[dict]) -> int:
        if not rows:
            print("reconciliation: no drift")
            return 0
        print(f"reconciliation: {len(rows)} drift row(s)")
        for r in rows[:50]:
            print(
                f"  experiment={r['experiment_id']} "
                f"total={r['recorded_total']}/{r['expected_total']} "
                f"metrics={r['recorded_metrics']}/{r['expected_metrics']} "
                f"anomalies={r['recorded_anomalies']}/{r['expected_anomalies']}",
            )
        if len(rows) > 50:
            print(f"  ...{len(rows) - 50} more")
        return len(rows)

    report(find_drift())


summary_reconciliation()
