import {
  TOPICS,
  NonRetryableProcessingError,
  RetryableProcessingError,
  getRedis,
  summaryKey,
  type RawEventMessage,
  type ProcessedEventMessage,
} from '@labflow/shared';
import { prisma } from '../lib/prisma';
import { config } from '../config';
import { normalize } from './normalize';
import { applySummary, deriveDelta } from './summary';
import {
  cacheRefreshTotal,
  duplicateEventsTotal,
  processedEventsTotal,
} from '../lib/metrics';
import type { Producer } from 'kafkajs';

export class HandlerDeps {
  constructor(public producer: Producer) {}
}

export async function handleRawEvent(
  message: RawEventMessage,
  deps: HandlerDeps,
): Promise<{ status: 'processed' | 'duplicate' }> {
  const existing = await prisma.processedEvent.findUnique({ where: { eventId: message.event_id } });
  if (existing) {
    duplicateEventsTotal.inc({ event_type: message.event_type });
    await prisma.rawEvent.updateMany({
      where: { eventId: message.event_id, processingStatus: { not: 'PROCESSED' } },
      data: { processingStatus: 'PROCESSED' },
    });
    return { status: 'duplicate' };
  }

  const normalized = normalize(message);
  const delta = deriveDelta(normalized);

  await prisma.$transaction(async (tx) => {
    const raw = await tx.rawEvent.findUnique({ where: { eventId: message.event_id } });
    if (!raw) {
      throw new RetryableProcessingError(
        `raw event ${message.event_id} not yet visible — retry`,
      );
    }
    await tx.processedEvent.create({
      data: {
        eventId: message.event_id,
        experimentId: message.experiment_id,
        eventType: message.event_type,
        normalizedJson: normalized.normalized,
        processorVersion: config.processorVersion,
      },
    });
    await applySummary(tx, message.experiment_id, delta);
    await tx.rawEvent.update({
      where: { eventId: message.event_id },
      data: { processingStatus: 'PROCESSED' },
    });
  });

  await refreshCache(message.experiment_id);

  const processedMsg: ProcessedEventMessage = {
    event_id: message.event_id,
    experiment_id: message.experiment_id,
    event_type: message.event_type,
    processed_at: new Date().toISOString(),
    processor_version: config.processorVersion,
    normalized: normalized.normalized,
  };
  await deps.producer.send({
    topic: TOPICS.PROCESSED,
    messages: [
      {
        key: message.experiment_id,
        value: JSON.stringify(processedMsg),
        headers: { 'event-type': message.event_type },
      },
    ],
  });

  processedEventsTotal.inc({ event_type: message.event_type });
  return { status: 'processed' };
}

async function refreshCache(experimentId: string): Promise<void> {
  const summary = await prisma.experimentSummary.findUnique({ where: { experimentId } });
  if (!summary) return;
  const redis = getRedis();
  await redis.set(
    summaryKey(experimentId),
    JSON.stringify(summary),
    'EX',
    config.redisSummaryTtlSeconds,
  );
  cacheRefreshTotal.inc({ cache: 'experiment_summary', kind: 'write' });
}

export function classifyError(err: unknown): 'retryable' | 'permanent' {
  if (err instanceof NonRetryableProcessingError) return 'permanent';
  if (err instanceof RetryableProcessingError) return 'retryable';
  // Treat parse / validation problems as permanent; everything else retryable.
  if (err instanceof SyntaxError) return 'permanent';
  return 'retryable';
}
