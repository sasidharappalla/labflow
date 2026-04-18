import { prisma } from '../lib/prisma';
import { getProducer } from '../lib/kafka';
import { TOPICS, NotFoundError, type RawEventMessage } from '@labflow/shared';
import { replayRequestsTotal, dlqEventsTotal } from '../metrics/registry';

export async function replayDeadLetter(deadLetterId: string) {
  const dl = await prisma.deadLetterEvent.findUnique({ where: { id: deadLetterId } });
  if (!dl) {
    replayRequestsTotal.inc({ kind: 'dlq', result: 'not_found' });
    throw new NotFoundError(`dead letter ${deadLetterId} not found`);
  }
  const raw = await prisma.rawEvent.findUnique({ where: { eventId: dl.eventId } });
  if (!raw) {
    replayRequestsTotal.inc({ kind: 'dlq', result: 'raw_missing' });
    throw new NotFoundError(`raw event ${dl.eventId} not found`);
  }

  const message: RawEventMessage = {
    event_id: raw.eventId,
    batch_id: raw.batchId,
    experiment_id: raw.experimentId,
    event_type: raw.eventType as RawEventMessage['event_type'],
    occurred_at: raw.occurredAt.toISOString(),
    received_at: raw.receivedAt.toISOString(),
    source: 'replay',
    payload: raw.payloadJson,
  };

  const producer = await getProducer();
  await producer.send({
    topic: TOPICS.RAW,
    messages: [
      {
        key: raw.experimentId,
        value: JSON.stringify(message),
        headers: { 'event-type': raw.eventType, 'replay': 'true' },
      },
    ],
  });

  await prisma.$transaction([
    prisma.deadLetterEvent.update({
      where: { id: dl.id },
      data: { replayedAt: new Date(), replayCount: { increment: 1 } },
    }),
    prisma.rawEvent.update({
      where: { eventId: raw.eventId },
      data: { processingStatus: 'PENDING' },
    }),
  ]);

  await refreshDlqGauge();
  replayRequestsTotal.inc({ kind: 'dlq', result: 'ok' });
  return { id: dl.id, event_id: dl.eventId, status: 'replayed' as const };
}

export async function replayBatch(batchId: string) {
  const batch = await prisma.ingestionBatch.findUnique({ where: { id: batchId } });
  if (!batch) {
    replayRequestsTotal.inc({ kind: 'batch', result: 'not_found' });
    throw new NotFoundError(`batch ${batchId} not found`);
  }
  const events = await prisma.rawEvent.findMany({
    where: { batchId, processingStatus: { in: ['FAILED', 'DLQ'] } },
  });
  if (events.length === 0) {
    replayRequestsTotal.inc({ kind: 'batch', result: 'noop' });
    return { batch_id: batchId, replayed: 0 };
  }
  const producer = await getProducer();
  await producer.send({
    topic: TOPICS.RAW,
    messages: events.map((raw) => {
      const message: RawEventMessage = {
        event_id: raw.eventId,
        batch_id: raw.batchId,
        experiment_id: raw.experimentId,
        event_type: raw.eventType as RawEventMessage['event_type'],
        occurred_at: raw.occurredAt.toISOString(),
        received_at: raw.receivedAt.toISOString(),
        source: 'replay-batch',
        payload: raw.payloadJson,
      };
      return {
        key: raw.experimentId,
        value: JSON.stringify(message),
        headers: { 'event-type': raw.eventType, 'replay': 'true' },
      };
    }),
  });
  await prisma.rawEvent.updateMany({
    where: { batchId, processingStatus: { in: ['FAILED', 'DLQ'] } },
    data: { processingStatus: 'PENDING' },
  });
  replayRequestsTotal.inc({ kind: 'batch', result: 'ok' });
  return { batch_id: batchId, replayed: events.length };
}

export async function refreshDlqGauge(): Promise<void> {
  const count = await prisma.deadLetterEvent.count({ where: { replayedAt: null } });
  dlqEventsTotal.set(count);
}
