# Architecture

## Services

```
┌────────┐   POST /events/batch   ┌─────────┐   research.events.raw    ┌──────────────┐
│ Client ├───────────────────────▶│   API   ├─────────────────────────▶│  Processor   │
└────────┘                        │ Express │                          │  consumer    │
                                  └────┬────┘                          └──────┬───────┘
                                       │                                      │
                                       │ writes batch + raw_events            │ writes processed_events,
                                       │                                      │ updates summary, refresh cache
                                       ▼                                      ▼
                                  ┌──────────┐                          ┌──────────┐
                                  │ Postgres │                          │  Redis   │
                                  └────┬─────┘                          └────┬─────┘
                                       ▲                                      │
                                       │ source of truth                      │ hot reads
                                       │                                      ▼
                                  ┌────┴─────────┐                       ┌─────────┐
                                  │ Notifier     │◀──research.events.processed───┤ Kafka │
                                  │ delivery+DLQ │                       └─────────┘
                                  └──────────────┘
```

## Topic flow

- `research.events.raw` — produced by API, consumed by processor.
- `research.events.processed` — produced by processor, consumed by notifier.
- `research.events.notifications` — reserved for fanout to additional sinks (operator notifications, audit, etc.).
- `research.events.dlq` — terminal failure topic. Both processor and notifier publish here after exhaustion.

## Idempotency

`event_id` (UUIDv4 from the producer) is the idempotency anchor. Postgres enforces uniqueness on
`raw_events.event_id` and `processed_events.event_id`. The processor checks `processed_events`
before doing any work; if the row exists the message is treated as a duplicate and acknowledged.

## Retry & DLQ

- Processor uses bounded exponential backoff (`PROCESSOR_MAX_RETRIES`, default 3) for retryable errors.
- `NonRetryableProcessingError` short-circuits to DLQ on the first attempt.
- Notifier simulates downstream delivery with a configurable failure rate; it retries up to
  `NOTIFIER_MAX_RETRIES` (default 4) times before writing a `dead_letter_events` row and DLQ message.
- Replay is operator-driven: `POST /api/v1/dlq/:id/replay` republishes the original raw event
  envelope and clears the `replayedAt` timestamp.

## Caching

Redis stores experiment summaries with a TTL (`REDIS_SUMMARY_TTL_SECONDS`, default 600s).
The processor performs write-through refresh after each successful update. The API falls back to
Postgres on cache miss and re-populates the cache so the cache stays consistent with the source
of truth even after restarts.

## Scheduled orchestration (Airflow)

A separate Airflow stack (`infra/airflow/docker-compose.yml`) runs three DAGs that
sit *beside* the Kafka pipeline, not inside it:

| DAG                       | Schedule         | What it does                                                                           |
| ------------------------- | ---------------- | -------------------------------------------------------------------------------------- |
| `dlq_replay_report`       | daily, 06:00 UTC | Pulls `/api/v1/dlq`, classifies by reason/topic, auto-replays transient whitelist      |
| `summary_reconciliation`  | nightly, 02:30   | Recomputes counts from `processed_events`, reports drift vs `experiment_summaries`     |
| `cache_warmup`            | every 30 min     | Looks up recently-active experiments, calls `GET /experiments/:id/summary` to warm Redis |

DAGs only call the existing HTTP API or run read-only SQL via PostgresHook. They
never publish to Kafka, never bypass the processor, and never touch Redis directly.

## Observability

Each service exposes Prometheus metrics on its own port. Prometheus scrapes them; Grafana provides
the bundled `LabFlow` dashboard. Structured pino logs include `request_id` and event-level keys
to support tracing a single ingestion through to delivery.
