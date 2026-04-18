import type { Consumer, Producer } from 'kafkajs';
import { TOPICS, createLogger, type ProcessedEventMessage } from '@labflow/shared';
import { prisma } from '../lib/prisma';
import { config } from '../config';
import { deliver } from '../services/delivery';
import { recordDeadLetter } from '../services/dlq';
import {
  notificationAttemptsTotal,
  notificationDuration,
  notificationFailuresTotal,
} from '../lib/metrics';

const log = createLogger('notifier');

function backoffMs(attempt: number): number {
  return Math.min(2_000, 50 * 2 ** Math.max(0, attempt - 1));
}

export async function startProcessedConsumer(
  consumer: Consumer,
  producer: Producer,
): Promise<void> {
  await consumer.subscribe({ topic: TOPICS.PROCESSED, fromBeginning: false });

  await consumer.run({
    autoCommit: true,
    eachMessage: async ({ topic, message }) => {
      const value = message.value?.toString('utf8') ?? '';
      let parsed: ProcessedEventMessage;
      try {
        parsed = JSON.parse(value) as ProcessedEventMessage;
      } catch (err) {
        await recordDeadLetter({
          producer,
          eventId: message.key?.toString('utf8') ?? `unparseable-${Date.now()}`,
          originalTopic: topic,
          reason: `JSON parse error: ${(err as Error).message}`,
          payload: value,
        });
        return;
      }

      const childLog = log.child({
        event_id: parsed.event_id,
        event_type: parsed.event_type,
        experiment_id: parsed.experiment_id,
      });

      let lastError: unknown = null;
      for (let attempt = 1; attempt <= config.maxRetries; attempt++) {
        const stop = notificationDuration.startTimer({ destination: config.destination, result: 'pending' });
        try {
          const result = await deliver({ payload: parsed });
          stop({ destination: result.destination, result: 'success' });
          await prisma.deliveryAttempt.create({
            data: {
              eventId: parsed.event_id,
              destination: result.destination,
              attemptNumber: attempt,
              status: 'SUCCESS',
            },
          });
          notificationAttemptsTotal.inc({ destination: result.destination, result: 'success' });
          childLog.info({ attempt, destination: result.destination }, 'delivered');
          return;
        } catch (err) {
          stop({ destination: config.destination, result: 'failure' });
          lastError = err;
          await prisma.deliveryAttempt.create({
            data: {
              eventId: parsed.event_id,
              destination: config.destination,
              attemptNumber: attempt,
              status: 'FAILURE',
              errorMessage: (err as Error).message,
            },
          });
          notificationAttemptsTotal.inc({ destination: config.destination, result: 'failure' });
          if (attempt < config.maxRetries) {
            await new Promise((r) => setTimeout(r, backoffMs(attempt)));
          }
        }
      }

      notificationFailuresTotal.inc({ destination: config.destination });
      childLog.error(
        { err: (lastError as Error)?.message, attempts: config.maxRetries },
        'delivery exhausted — DLQ',
      );
      await recordDeadLetter({
        producer,
        eventId: parsed.event_id,
        eventType: parsed.event_type,
        originalTopic: topic,
        reason: `delivery exhausted: ${(lastError as Error)?.message ?? 'unknown'}`,
        payload: parsed,
      });
    },
  });
}
