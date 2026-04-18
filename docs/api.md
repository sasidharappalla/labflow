# API reference

All routes prefixed with `/api/v1`. Health and metrics live at the root.

## Ingestion

### `POST /api/v1/events/batch`

```jsonc
// request
{
  "source": "lab-pc-12",
  "batch_id": "<optional uuid>",
  "events": [
    {
      "event_id": "<uuid>",
      "experiment_id": "exp-1",
      "event_type": "METRIC_CAPTURED",
      "occurred_at": "2026-04-18T10:06:00.000Z",
      "payload": { "metric_name": "temp", "metric_value": 22.4, "unit": "C" }
    }
  ]
}
```

```jsonc
// response 202 (or 422 if all events rejected)
{
  "batch_id": "...",
  "accepted_count": 1,
  "rejected_count": 0,
  "status": "ACCEPTED",
  "rejections": []
}
```

## Query

| Method | Path                                              | Description                              |
| ------ | ------------------------------------------------- | ---------------------------------------- |
| GET    | `/api/v1/experiments/:id`                         | Experiment metadata + latest summary     |
| GET    | `/api/v1/experiments/:id/timeline?limit=200`      | Ordered raw/processed timeline           |
| GET    | `/api/v1/experiments/:id/summary`                 | Cached summary (Redis → Postgres)        |
| GET    | `/api/v1/batches/:id`                             | Batch metadata + counts by status        |
| GET    | `/api/v1/dlq?limit=&topic=&since=&include_replayed=` | Dead-letter listing                   |

## Operator

| Method | Path                                  | Description                            |
| ------ | ------------------------------------- | -------------------------------------- |
| POST   | `/api/v1/dlq/:deadLetterId/replay`    | Republish original event to raw topic  |
| POST   | `/api/v1/batches/:batchId/replay`     | Replay all DLQ/FAILED events in batch  |

## Ops

| Method | Path        | Description                                    |
| ------ | ----------- | ---------------------------------------------- |
| GET    | `/health`   | Liveness                                       |
| GET    | `/ready`    | Readiness — pings Postgres, Redis, Kafka       |
| GET    | `/metrics`  | Prometheus metrics                             |
