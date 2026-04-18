import { randomUUID } from 'node:crypto';
import { prisma } from '../lib/prisma';
import { getProducer } from '../lib/kafka';
import {
  TOPICS,
  validateEvent,
  type IngestionEvent,
  type RawEventMessage,
} from '@labflow/shared';
import { ingestedEventsTotal, rejectedEventsTotal } from '../metrics/registry';

export interface IngestRejection {
  index: number;
  reason: string;
}

export interface IngestResult {
  batch_id: string;
  accepted_count: number;
  rejected_count: number;
  status: 'ACCEPTED' | 'PARTIAL' | 'REJECTED';
  rejections: IngestRejection[];
}

export async function ingestBatch(input: {
  source: string;
  batch_id?: string;
  events: unknown[];
}): Promise<IngestResult> {
  const batchId = input.batch_id ?? randomUUID();
  const validations = input.events.map((raw, index) => ({ index, ...validateEvent(raw) }));
  const accepted = validations.filter((v) => v.ok) as Array<
    { index: number; ok: true; event: IngestionEvent }
  >;
  const rejections: IngestRejection[] = validations
    .filter((v) => !v.ok)
    .map((v) => ({ index: v.index, reason: (v as { reason: string }).reason }));

  const status: IngestResult['status'] =
    accepted.length === 0 ? 'REJECTED' : rejections.length === 0 ? 'ACCEPTED' : 'PARTIAL';

  await prisma.ingestionBatch.create({
    data: {
      id: batchId,
      source: input.source,
      batchSize: input.events.length,
      status,
      failedCount: rejections.length,
      metadataJson: { rejections: rejections.slice(0, 50) },
    },
  });

  if (accepted.length > 0) {
    const receivedAt = new Date();
    const projectIds = new Set<string>();
    const experimentIds = new Set<string>();
    for (const { event } of accepted) {
      experimentIds.add(event.experiment_id);
      if (event.event_type === 'EXPERIMENT_STARTED') {
        projectIds.add(event.payload.project_id);
      }
    }

    await prisma.$transaction(async (tx) => {
      for (const projectId of projectIds) {
        await tx.project.upsert({
          where: { id: projectId },
          create: { id: projectId, name: `project-${projectId.slice(0, 8)}`, owner: input.source },
          update: {},
        });
      }
      for (const experimentId of experimentIds) {
        const startedEvent = accepted.find(
          (a) => a.event.experiment_id === experimentId && a.event.event_type === 'EXPERIMENT_STARTED',
        );
        const projectId =
          startedEvent && startedEvent.event.event_type === 'EXPERIMENT_STARTED'
            ? startedEvent.event.payload.project_id
            : undefined;

        if (projectId) {
          await tx.project.upsert({
            where: { id: projectId },
            create: { id: projectId, name: `project-${projectId.slice(0, 8)}`, owner: input.source },
            update: {},
          });
          await tx.experiment.upsert({
            where: { id: experimentId },
            create: {
              id: experimentId,
              projectId,
              status: 'PENDING',
              sourceSystem: input.source,
            },
            update: {},
          });
        } else {
          const existing = await tx.experiment.findUnique({ where: { id: experimentId } });
          if (!existing) {
            const fallback = await tx.project.upsert({
              where: { id: '00000000-0000-0000-0000-000000000000' },
              create: {
                id: '00000000-0000-0000-0000-000000000000',
                name: 'unassigned',
                owner: 'system',
              },
              update: {},
            });
            await tx.experiment.create({
              data: {
                id: experimentId,
                projectId: fallback.id,
                status: 'PENDING',
                sourceSystem: input.source,
              },
            });
          }
        }
      }

      await tx.rawEvent.createMany({
        data: accepted.map(({ event }) => ({
          batchId,
          eventId: event.event_id,
          experimentId: event.experiment_id,
          eventType: event.event_type,
          payloadJson: event.payload as object,
          occurredAt: new Date(event.occurred_at),
          receivedAt,
          processingStatus: 'PENDING',
        })),
        skipDuplicates: true,
      });
    });

    const producer = await getProducer();
    const messages = accepted.map(({ event }) => {
      const message: RawEventMessage = {
        event_id: event.event_id,
        batch_id: batchId,
        experiment_id: event.experiment_id,
        event_type: event.event_type,
        occurred_at: event.occurred_at,
        received_at: receivedAt.toISOString(),
        source: input.source,
        payload: event.payload,
      };
      return {
        key: event.experiment_id,
        value: JSON.stringify(message),
        headers: { 'event-type': event.event_type, 'batch-id': batchId },
      };
    });
    await producer.send({ topic: TOPICS.RAW, messages });

    for (const { event } of accepted) {
      ingestedEventsTotal.inc({ event_type: event.event_type, source: input.source });
    }
  }

  for (const r of rejections) {
    rejectedEventsTotal.inc({ reason: r.reason.slice(0, 64) });
  }

  return {
    batch_id: batchId,
    accepted_count: accepted.length,
    rejected_count: rejections.length,
    status,
    rejections,
  };
}
