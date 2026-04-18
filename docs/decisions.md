# Architecture decision records

Brief and honest. Defend each in an interview.

## ADR-001: Kafka over RabbitMQ

Kafka's partition + offset model gives us replay and consumer-group semantics out of the box.
A research workflow with bursts of events benefits more from Kafka's append-log durability than
from RabbitMQ's per-message ack model. RabbitMQ would have been faster to set up but a worse
match for "replay last 24h" or "rewind a partition" scenarios that the resume bullets imply.

## ADR-002: Postgres is the source of truth

Every state change is captured in Postgres before any cache writes. Redis is allowed to be wrong
or empty; Postgres is not. This keeps recovery scenarios simple — restart any service and rebuild
caches from the database.

## ADR-003: Redis as cache and coordinator only

Redis stores the experiment summary cache (write-through with TTL) and is available for
short-term idempotency markers and ephemeral coordination. We deliberately do not store any
business-critical state in Redis. If Redis is unavailable, requests degrade to Postgres reads
and writes succeed normally.

## ADR-004: TypeScript + Express

Express is boring, well-understood, and gives us total control over middleware composition.
Nest or Fastify would have been fine; Express keeps the code shape close to what reviewers
expect. TypeScript is non-negotiable: we want compile-time guarantees on Kafka payload shapes
and Prisma types.

## ADR-005: Operator-driven replay only

Auto-replay loops are how systems amplify outages. Replay is an explicit `POST` endpoint that an
operator (or runbook) invokes. Each replay increments `replay_count` and updates `replayedAt`,
which is enough for an audit trail without building a full job runner.

## ADR-006: Single Kafka broker for local dev

`bitnami/kafka:3.7` in KRaft mode keeps `docker compose up` to one container instead of two
(no Zookeeper). Production would obviously use a multi-broker cluster; documenting that is
cheaper than building it for a portfolio repo.

## ADR-007: Simulated downstream delivery in Notifier

The notifier exists to demonstrate retry/backoff/DLQ. We simulate failure with
`NOTIFIER_FAILURE_RATE` rather than wire up a real webhook target — the failure mode is what
matters, and using a real target adds setup cost without improving the engineering story.

## ADR-009: Airflow as supporting orchestrator, not a streaming engine

Kafka stays the spine for live event processing. Airflow is added strictly for
**scheduled operational workflows** that don't fit the streaming model:

- daily DLQ replay reports + bounded auto-replay of transient failures,
- nightly drift checks between `experiment_summaries` and `processed_events`,
- periodic Redis cache warm-up for hot experiments.

What Airflow is **not** allowed to do here:
- process individual events,
- sit in the live ingestion path,
- duplicate any business logic that the processor already owns.

DAGs call the existing HTTP API (replay, summary) or run read-only SQL via
PostgresHook. This keeps the boundary clean: if Airflow disappears tomorrow,
the platform still works — we just lose the scheduled audits.

## ADR-008: No outbox pattern (yet)

The API publishes to Kafka after committing the Postgres write. If the producer crashes between
the two, those events are lost. This is acceptable for the demo and explicitly listed as a
"future improvement" in the README. Adding an outbox + relay would be the right next step for
production-grade exactly-once semantics.
