"""Daily DLQ replay report.

Pulls open DLQ items from the LabFlow API, classifies them by failure reason,
prints a summary, and auto-replays the subset that match a transient-error
whitelist. Anything else is left for an operator to inspect.

This DAG never bypasses the existing replay endpoint — it just calls it.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta

from airflow.decorators import dag, task

from common import api_get, api_post, is_transient_reason


@dag(
    dag_id="dlq_replay_report",
    description="Daily report and bounded auto-replay of DLQ items",
    schedule="0 6 * * *",  # 06:00 UTC daily
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["labflow", "ops"],
)
def dlq_replay_report():
    @task
    def fetch_open_dlq() -> list[dict]:
        body = api_get("/api/v1/dlq?limit=500&include_replayed=false")
        return body.get("items", [])

    @task
    def classify(items: list[dict]) -> dict:
        by_reason: Counter[str] = Counter()
        by_topic: Counter[str] = Counter()
        replay_candidates: list[str] = []
        for item in items:
            reason = item.get("reason", "")
            by_reason[reason[:80]] += 1
            by_topic[item.get("originalTopic", "unknown")] += 1
            if is_transient_reason(reason):
                replay_candidates.append(item["id"])
        print(f"DLQ open count: {len(items)}")
        print("By topic:")
        for topic, count in by_topic.most_common():
            print(f"  {count:>5}  {topic}")
        print("Top reasons:")
        for reason, count in by_reason.most_common(10):
            print(f"  {count:>5}  {reason}")
        print(f"Replay candidates (transient whitelist): {len(replay_candidates)}")
        return {
            "total": len(items),
            "candidates": replay_candidates,
            "by_topic": dict(by_topic),
            "by_reason": dict(by_reason.most_common(10)),
        }

    @task
    def replay_candidates(report: dict, max_replays: int = 50) -> dict:
        candidates = report["candidates"][:max_replays]
        ok, failed = 0, 0
        for dl_id in candidates:
            try:
                api_post(f"/api/v1/dlq/{dl_id}/replay")
                ok += 1
            except Exception as exc:  # noqa: BLE001 — we want to log and keep going
                failed += 1
                print(f"replay {dl_id} failed: {exc}")
        print(f"replayed ok={ok} failed={failed}")
        return {"replayed_ok": ok, "replayed_failed": failed}

    items = fetch_open_dlq()
    report = classify(items)
    replay_candidates(report)


dlq_replay_report()
