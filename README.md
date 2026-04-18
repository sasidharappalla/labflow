<div align="center">

# LabFlow

**An event-driven research workflow platform.**
Ingests bursts of experiment events, routes them through Kafka, processes them
idempotently, caches hot summaries in Redis, and exposes operator tooling for
replay, reconciliation, and dead-letter recovery.

[Architecture](docs/architecture.md) ·
[API reference](docs/api.md) ·
[Decision records](docs/decisions.md)

</div>

---

## Why this exists

Internal research tools generate **bursty, multi-source experiment events** —
sample readings, captured metrics, anomalies, completion signals. They need to
be validated, deduplicated, routed, processed, queried, and recovered when
things break. LabFlow is the backend that makes that boring instead of scary.

Built to demonstrate, with real code:

- **event-driven design** with explicit topic boundaries
- **idempotent consumers** keyed on a stable `event_id`
- **bounded retries with exponential backoff + jitter**, then a real DLQ
- **operator-driven replay** (no auto-replay loops)
- **write-through Redis caching** with TTL and miss-fallback to Postgres
- **scheduled orchestration** (Airflow) layered next to the live pipeline, not on top of it
- **observability** that an on-call engineer would actually use

---

## Architecture at a glance

```
                                           ┌───────────────────────────────────┐
                                           │        Operators / Tools          │
                                           └──────────────────┬────────────────┘
                                                              │ HTTP
                              ┌───────────────────────────────▼────────────────────────────────┐
                              │                       API service                              │
                              │  POST /events/batch   GET /experiments/:id/timeline            │
                              │  GET  /dlq            POST /dlq/:id/replay                     │
                              │  GET  /ready          GET  /metrics                            │
                              └───┬───────────────────┬──────────────────────────────┬─────────┘
                                  │ batch + raw_events│ source-of-truth reads/writes │ produce
                                  ▼                   ▼                              ▼
                              ┌───────────┐      ┌─────────────┐               ┌───────────────────┐
                              │ Postgres  │◀────▶│ Prisma ORM  │               │ Kafka              │
                              │ (truth)   │      └─────────────┘               │ research.events.*  │
                              └─────▲─────┘                                    └────────┬───────────┘
              read-only SQL ┌──────┘                              consume raw           │
                            │                                                           ▼
                            │                              ┌────────────────────────────────────────┐
                            │                              │ Processor                              │
                            │                              │  • dedupe by event_id                  │
                            │                              │  • normalize payload                   │
                            │                              │  • update experiment summary           │
                            │                              │  • write-through Redis cache           │
                            │                              │  • emit research.events.processed      │
                            │                              └────────────┬───────────────────────────┘
                            │                                           │ consume processed
                            │                                           ▼
                            │                              ┌────────────────────────────────────────┐
                            │                              │ Notifier                               │
                            │                              │  • simulated downstream delivery       │
                            │                              │  • bounded retries → DLQ on exhaust    │
                            │                              └────────────────────────────────────────┘
                            │
                            │              ┌─────────────────────────────────────────────────────┐
                            └─────────────▶│ Airflow (scheduled ops only — never in live path)   │
                                           │  • dlq_replay_report          (daily)               │
                                           │  • summary_reconciliation     (nightly)             │
                                           │  • cache_warmup               (every 30 min)        │
                                           └─────────────────────────────────────────────────────┘
```

Full diagram and topic flow: [`docs/architecture.md`](docs/architecture.md).

---

## Tech stack

Every dependency is here because it's actively used in the codebase. Nothing
listed for resume padding.

### Languages & runtime
| Layer            | Choice                                  |
| ---------------- | --------------------------------------- |
| Services         | **Node.js 20** + **TypeScript 5**       |
| DAGs             | **Python 3.11**                         |
| Build & test     | **tsx**, **Vitest**, **Supertest**, **pytest** |
| Lint & format    | **ESLint**, **Prettier**                |

### API service (`apps/api`)
| Concern              | Library                                      |
| -------------------- | -------------------------------------------- |
| HTTP framework       | **Express 4**                                |
| Schema validation    | **Zod**                                      |
| Security headers     | **helmet**, **cors**                         |
| Rate limiting        | **express-rate-limit**                       |
| Request logging      | **pino-http** (structured JSON, redacted)    |
| ORM                  | **Prisma 5** (PostgreSQL)                    |
| Kafka client         | **kafkajs**                                  |
| Redis client         | **ioredis**                                  |
| Metrics              | **prom-client** (`/metrics`)                 |
| Env handling         | **dotenv**                                   |

### Processor service (`apps/processor`)
| Concern              | Library / pattern                                       |
| -------------------- | ------------------------------------------------------- |
| Kafka consumer       | **kafkajs** consumer group (`labflow-processor`)        |
| Idempotency          | unique key on `processed_events.event_id` + lookup-then-insert |
| Retry policy         | bounded exponential backoff + 20 % jitter, custom error taxonomy |
| Cache strategy       | write-through to Redis with configurable TTL            |
| Metrics              | **prom-client** on a dedicated port                     |

### Notifier service (`apps/notifier`)
| Concern              | Library / pattern                                  |
| -------------------- | -------------------------------------------------- |
| Kafka consumer       | **kafkajs** consumer group (`labflow-notifier`)    |
| Delivery simulation  | configurable failure rate for retry-pipeline drills |
| Retry + DLQ          | bounded retries, then `dead_letter_events` row + `research.events.dlq` message |
| Persistence          | **Prisma** (`delivery_attempts`, `dead_letter_events`) |

### Shared package (`packages/shared`)
- Discriminated-union **Zod** event schemas (one per event type)
- Typed Kafka message contracts (`RawEventMessage`, `ProcessedEventMessage`, `DlqMessage`)
- Pino logger factory with header redaction
- Kafka / Redis client wrappers with health probes
- Error taxonomy: `ValidationError`, `NotFoundError`, `DependencyUnavailableError`, `RetryableProcessingError`, `NonRetryableProcessingError`

### Storage & messaging
| Component       | Version            | Role                                                     |
| --------------- | ------------------ | -------------------------------------------------------- |
| **PostgreSQL**  | 16-alpine          | Source of truth — batches, events, summaries, DLQ        |
| **Redis**       | 7-alpine           | Hot summary cache (write-through, TTL)                   |
| **Apache Kafka**| 3.7 (KRaft mode)   | `research.events.{raw,processed,notifications,dlq}`      |

### Scheduled orchestration
| Component       | Version  | Role                                                          |
| --------------- | -------- | ------------------------------------------------------------- |
| **Apache Airflow** | 2.9.2 | LocalExecutor — DLQ replay, reconciliation, cache warm-up DAGs |

### Observability
| Component        | Version | Role                                              |
| ---------------- | ------- | ------------------------------------------------- |
| **Prometheus**   | 2.51    | Scrapes `/metrics` from API, processor, notifier  |
| **Grafana**      | 10.4    | Auto-provisioned LabFlow dashboard                |

### Tooling & infrastructure
- **Docker Compose** — base stack (Postgres, Redis, Kafka, Prometheus, Grafana) and Airflow stack live in separate compose files
- **npm workspaces** monorepo (`apps/*`, `packages/*`)
- **GitHub Actions** CI — lint, unit tests, build against ephemeral Postgres + Redis services
- **Prisma Migrate** for schema evolution

---

## Reliability features (and where they live in the code)

| Concern                           | Implementation                                                                 |
| --------------------------------- | ------------------------------------------------------------------------------ |
| Idempotent processing             | `apps/processor/src/services/handler.ts` — lookup `processed_events` before work |
| Transactional summary updates     | `apps/processor/src/services/summary.ts` — single Prisma `$transaction`        |
| Retry policy                      | `apps/processor/src/services/retry.ts` — exponential backoff with jitter, capped |
| Error taxonomy                    | `packages/shared/src/errors/index.ts` — drives retry-vs-DLQ routing             |
| Dead-letter persistence + topic   | `apps/processor/src/services/dlq.ts`, `apps/notifier/src/services/dlq.ts`       |
| Operator-driven replay            | `apps/api/src/services/replay.ts` + `POST /api/v1/dlq/:id/replay`               |
| Liveness / readiness split        | `apps/api/src/routes/health.ts` — pings Postgres, Redis, Kafka separately       |
| Graceful shutdown                 | `apps/api/src/index.ts` — disconnects producer, Prisma, Redis on SIGTERM        |

---

## Observability checklist

- `/metrics` on **all three services** with Node defaults + LabFlow counters/histograms
- Custom metrics: `labflow_ingested_events_total`, `labflow_processed_events_total`,
  `labflow_duplicate_events_total`, `labflow_dlq_events_total`,
  `labflow_cache_hits_total`, `labflow_cache_misses_total`,
  `labflow_notification_attempts_total`, `labflow_notification_failures_total`,
  `labflow_replay_requests_total`, plus latency histograms per stage
- Pino structured JSON logs with `request_id`, event-level keys (`event_id`,
  `experiment_id`, `batch_id`), and header redaction
- Bundled Grafana dashboard auto-provisioned from
  `infra/grafana/dashboards/labflow.json`

---

## Run it locally

```bash
git clone https://github.com/sasidharappalla/labflow.git
cd labflow

cp .env.example .env
npm install

# Base stack: postgres, redis, kafka, prometheus, grafana
npm run infra:up

# DB schema + seed data (2 projects, 4 experiments)
npm run db:migrate
npm run db:seed

# All three services in watch mode
npm run dev
```

Smoke test the full ingestion → processing → caching path:

```bash
npm run smoke
```

Optional: Airflow stack for scheduled DAGs:

```bash
npm run infra:airflow:up   # http://localhost:8080  (admin / admin)
```

Endpoints:

| URL                          | What it is                |
| ---------------------------- | ------------------------- |
| http://localhost:3000        | API                       |
| http://localhost:3000/metrics| API metrics               |
| http://localhost:3100/metrics| Processor metrics         |
| http://localhost:3200/metrics| Notifier metrics          |
| http://localhost:9090        | Prometheus                |
| http://localhost:3001        | Grafana (anonymous viewer)|
| http://localhost:8080        | Airflow (admin / admin)   |

---

## API quickstart

```bash
# Ingest a batch (mix of valid + 1 duplicate + 1 schema-invalid event)
curl -X POST http://localhost:3000/api/v1/events/batch \
  -H 'content-type: application/json' \
  -d @scripts/sample-batch.json

# Inspect the resulting experiment
curl http://localhost:3000/api/v1/experiments/aaaaaaaa-0000-0000-0000-000000000001

# Cached summary (Redis hit on second call)
curl http://localhost:3000/api/v1/experiments/aaaaaaaa-0000-0000-0000-000000000001/summary

# DLQ inspection + replay
curl 'http://localhost:3000/api/v1/dlq?include_replayed=false'
curl -X POST http://localhost:3000/api/v1/dlq/<dead_letter_id>/replay
```

Full reference: [`docs/api.md`](docs/api.md).

---

## Scheduled orchestration with Airflow

Kafka is the **live event spine**. Airflow runs **only scheduled operational
workflows** — never the live path, never per-event processing.

| DAG                       | Cron            | What it does                                                         |
| ------------------------- | --------------- | -------------------------------------------------------------------- |
| `dlq_replay_report`       | `0 6 * * *`     | Classify open DLQ items by reason/topic; auto-replay transient whitelist |
| `summary_reconciliation`  | `30 2 * * *`    | Recompute counts from `processed_events`; report drift vs summaries  |
| `cache_warmup`            | `*/30 * * * *`  | Hit `GET /experiments/:id/summary` for recently-active experiments   |

DAGs only call the existing HTTP API or run read-only SQL via `PostgresHook`.
Boundary rules live in [ADR-009](docs/decisions.md).

---

## Tests

```bash
# Unit tests (Vitest) — schemas, error taxonomy, normalize, retry/backoff, health routes
npm test

# Full pipeline integration test against the local stack
RUN_INTEGRATION=1 npm run test:integration

# DAG pure-logic tests
cd airflow/dags && python -m pytest tests/
```

CI (`.github/workflows/ci.yml`) runs lint, unit tests, and a build against
ephemeral Postgres + Redis services on every push.

---

## Repository layout

```
labflow/
├── apps/
│   ├── api/         Express HTTP layer, ingestion, query, replay endpoints
│   ├── processor/   Kafka consumer, dedupe, normalize, summary, cache write-through
│   └── notifier/    Processed-event consumer, simulated delivery, retry → DLQ
├── packages/
│   └── shared/      Zod schemas, message contracts, logger, kafka/redis wrappers, errors
├── prisma/          Schema, migrations, seed
├── airflow/
│   └── dags/        dlq_replay_report, summary_reconciliation, cache_warmup
├── infra/
│   ├── docker-compose.yml      Postgres / Redis / Kafka / Prometheus / Grafana
│   ├── airflow/docker-compose.yml  Airflow LocalExecutor stack
│   ├── prometheus/             Scrape config
│   └── grafana/                Provisioning + bundled dashboard JSON
├── scripts/         smoke-test.ts, replay-sample.ts, sample-batch.json
├── tests/integration/  end-to-end pipeline test
└── docs/            architecture.md, api.md, decisions.md (9 ADRs)
```

---

## Future improvements

- **Outbox pattern** around Postgres writes for exactly-once Kafka publish (current trade-off documented in ADR-008)
- **API key auth** on operator endpoints (skeleton already wired; just unset `API_KEY` to disable)
- **Bulk replay UI / CLI** on top of the existing replay endpoints
- **Multi-broker Kafka** in compose with topic provisioning + replication factor > 1
- **k6 / Artillery** load script and SLO-style latency dashboards
- **OpenTelemetry traces** spanning API → processor → notifier with the existing `request_id`

---

<div align="center">
<sub>Built to be defensible in an interview, line by line.</sub>
</div>
