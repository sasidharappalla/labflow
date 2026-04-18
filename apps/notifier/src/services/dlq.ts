import type { Producer } from 'kafkajs';
import { TOPICS, type DlqMessage } from '@labflow/shared';
import { prisma } from '../lib/prisma';
import { dlqEventsProducedTotal } from '../lib/metrics';

export async function recordDeadLetter(opts: {
  producer: Producer;
  eventId: string;
  eventType?: string;
  originalTopic: string;
  reason: string;
  payload: unknown;
}): Promise<void> {
  const now = new Date();
  await prisma.deadLetterEvent.upsert({
    where: { id: `${opts.eventId}:${opts.originalTopic}` },
    create: {
      id: `${opts.eventId}:${opts.originalTopic}`,
      eventId: opts.eventId,
      originalTopic: opts.originalTopic,
      reason: opts.reason.slice(0, 500),
      payloadJson: opts.payload as object,
      firstFailedAt: now,
      lastFailedAt: now,
    },
    update: { reason: opts.reason.slice(0, 500), lastFailedAt: now },
  });
  const message: DlqMessage = {
    event_id: opts.eventId,
    original_topic: opts.originalTopic,
    reason: opts.reason,
    payload: opts.payload,
    failed_at: now.toISOString(),
  };
  await opts.producer.send({
    topic: TOPICS.DLQ,
    messages: [{ key: opts.eventId, value: JSON.stringify(message) }],
  });
  dlqEventsProducedTotal.inc({
    event_type: opts.eventType ?? 'unknown',
    origin_topic: opts.originalTopic,
  });
}
