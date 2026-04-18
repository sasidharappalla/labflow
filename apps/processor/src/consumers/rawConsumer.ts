import type { Consumer, Producer } from 'kafkajs';
import { TOPICS, createLogger, type RawEventMessage } from '@labflow/shared';
import { HandlerDeps, classifyError, handleRawEvent } from '../services/handler';
import { withRetries } from '../services/retry';
import { writeDeadLetter } from '../services/dlq';
import { processingDuration, processingErrorsTotal } from '../lib/metrics';

const log = createLogger('processor.raw-consumer');

export async function startRawConsumer(consumer: Consumer, producer: Producer): Promise<void> {
  await consumer.subscribe({ topic: TOPICS.RAW, fromBeginning: false });
  const deps = new HandlerDeps(producer);

  await consumer.run({
    autoCommit: true,
    eachMessage: async ({ topic, partition, message }) => {
      const value = message.value?.toString('utf8') ?? '';
      let parsed: RawEventMessage;
      try {
        parsed = JSON.parse(value) as RawEventMessage;
      } catch (err) {
        processingErrorsTotal.inc({ event_type: 'unknown', kind: 'parse' });
        await writeDeadLetter({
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
        batch_id: parsed.batch_id,
        partition,
      });

      const stop = processingDuration.startTimer({ event_type: parsed.event_type });
      const outcome = await withRetries(
        () => handleRawEvent(parsed, deps),
        classifyError,
      );
      stop();

      if ('value' in outcome) {
        childLog.info({ result: outcome.value.status, attempts: outcome.attempts }, 'processed');
        return;
      }

      processingErrorsTotal.inc({
        event_type: parsed.event_type,
        kind: outcome.classification,
      });
      childLog.error(
        { err: (outcome.error as Error)?.message, attempts: outcome.attempts, kind: outcome.classification },
        'processing failed — sending to DLQ',
      );
      await writeDeadLetter({
        producer,
        eventId: parsed.event_id,
        eventType: parsed.event_type,
        originalTopic: topic,
        reason: `${outcome.classification}: ${(outcome.error as Error)?.message ?? 'unknown'}`,
        payload: parsed,
      });
    },
  });
}
