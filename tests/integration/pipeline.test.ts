import { describe, it, expect, beforeAll } from 'vitest';
import { PrismaClient } from '@prisma/client';
import { createKafka, makeConsumer, makeProducer, TOPICS, getRedis, summaryKey } from '@labflow/shared';
import { ingestBatch } from '../../apps/api/src/services/ingestion';
import { handleRawEvent, HandlerDeps } from '../../apps/processor/src/services/handler';
import { writeDeadLetter } from '../../apps/processor/src/services/dlq';
import { replayDeadLetter } from '../../apps/api/src/services/replay';
import { randomUUID } from 'node:crypto';

const RUN = process.env.RUN_INTEGRATION === '1';
const d = RUN ? describe : describe.skip;

const prisma = new PrismaClient();

async function consumeOne(topic: string, predicate: (v: unknown) => boolean, timeoutMs = 10_000) {
  const kafka = createKafka();
  const consumer = await makeConsumer(kafka, `test-${randomUUID()}`);
  await consumer.subscribe({ topic, fromBeginning: true });
  let resolved = false;
  return new Promise<unknown>((resolve, reject) => {
    const timer = setTimeout(() => {
      if (!resolved) {
        consumer.disconnect().catch(() => undefined);
        reject(new Error(`timed out waiting on topic ${topic}`));
      }
    }, timeoutMs);
    consumer
      .run({
        eachMessage: async ({ message }) => {
          if (resolved) return;
          try {
            const value = JSON.parse(message.value?.toString('utf8') ?? '{}');
            if (predicate(value)) {
              resolved = true;
              clearTimeout(timer);
              await consumer.disconnect();
              resolve(value);
            }
          } catch {
            // ignore parse failures
          }
        },
      })
      .catch(reject);
  });
}

d('end-to-end pipeline', () => {
  beforeAll(async () => {
    await prisma.$connect();
  }, 30_000);

  it('ingest -> processor -> summary -> cache; duplicate is no-op; failure -> DLQ -> replay', async () => {
    const projectId = randomUUID();
    const experimentId = randomUUID();
    const startEvent = {
      event_id: randomUUID(),
      experiment_id: experimentId,
      event_type: 'EXPERIMENT_STARTED',
      occurred_at: new Date().toISOString(),
      payload: { operator: 'tester', project_id: projectId },
    };
    const metricEvent = {
      event_id: randomUUID(),
      experiment_id: experimentId,
      event_type: 'METRIC_CAPTURED',
      occurred_at: new Date().toISOString(),
      payload: { metric_name: 'temp', metric_value: 30, unit: 'C' },
    };

    const result = await ingestBatch({
      source: 'integration-test',
      events: [startEvent, metricEvent],
    });
    expect(result.accepted_count).toBe(2);

    const onRaw = await consumeOne(TOPICS.RAW, (v) =>
      typeof v === 'object' && v !== null && (v as { event_id: string }).event_id === metricEvent.event_id,
    );
    expect(onRaw).toBeTruthy();

    const kafka = createKafka();
    const producer = await makeProducer(kafka);
    const deps = new HandlerDeps(producer);

    await handleRawEvent(
      {
        event_id: startEvent.event_id,
        batch_id: result.batch_id,
        experiment_id: experimentId,
        event_type: 'EXPERIMENT_STARTED',
        occurred_at: startEvent.occurred_at,
        received_at: new Date().toISOString(),
        source: 'integration-test',
        payload: startEvent.payload,
      },
      deps,
    );
    const first = await handleRawEvent(
      {
        event_id: metricEvent.event_id,
        batch_id: result.batch_id,
        experiment_id: experimentId,
        event_type: 'METRIC_CAPTURED',
        occurred_at: metricEvent.occurred_at,
        received_at: new Date().toISOString(),
        source: 'integration-test',
        payload: metricEvent.payload,
      },
      deps,
    );
    expect(first.status).toBe('processed');

    const dup = await handleRawEvent(
      {
        event_id: metricEvent.event_id,
        batch_id: result.batch_id,
        experiment_id: experimentId,
        event_type: 'METRIC_CAPTURED',
        occurred_at: metricEvent.occurred_at,
        received_at: new Date().toISOString(),
        source: 'integration-test',
        payload: metricEvent.payload,
      },
      deps,
    );
    expect(dup.status).toBe('duplicate');

    const summary = await prisma.experimentSummary.findUnique({ where: { experimentId } });
    expect(summary?.metricCount).toBe(1);
    expect(summary?.totalEvents).toBe(2);

    const cached = await getRedis().get(summaryKey(experimentId));
    expect(cached).toBeTruthy();

    // simulate failure -> DLQ -> replay
    const failingEvent = {
      event_id: randomUUID(),
      experiment_id: experimentId,
      event_type: 'METRIC_CAPTURED' as const,
      occurred_at: new Date().toISOString(),
      payload: { metric_name: 'flux', metric_value: 1, unit: 'A' },
    };
    await ingestBatch({ source: 'integration-test', events: [failingEvent] });
    await writeDeadLetter({
      producer,
      eventId: failingEvent.event_id,
      eventType: 'METRIC_CAPTURED',
      originalTopic: TOPICS.RAW,
      reason: 'simulated permanent fault',
      payload: failingEvent,
    });
    const dlq = await prisma.deadLetterEvent.findFirst({
      where: { eventId: failingEvent.event_id, replayedAt: null },
    });
    expect(dlq).toBeTruthy();

    if (dlq) {
      const replay = await replayDeadLetter(dlq.id);
      expect(replay.status).toBe('replayed');
    }

    await producer.disconnect();
  }, 60_000);
});
