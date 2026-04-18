import { prisma } from '../lib/prisma';
import { getRedis, summaryKey } from '@labflow/shared';
import { NotFoundError } from '@labflow/shared';
import { cacheHitsTotal, cacheMissesTotal } from '../metrics/registry';
import { config } from '../config';

export async function getExperiment(experimentId: string) {
  const exp = await prisma.experiment.findUnique({
    where: { id: experimentId },
    include: { summary: true, project: true },
  });
  if (!exp) throw new NotFoundError(`experiment ${experimentId} not found`);
  return {
    id: exp.id,
    project_id: exp.projectId,
    project_name: exp.project?.name,
    status: exp.status,
    started_at: exp.startedAt,
    completed_at: exp.completedAt,
    source_system: exp.sourceSystem,
    summary: exp.summary,
  };
}

export async function getTimeline(experimentId: string, limit = 200) {
  const exp = await prisma.experiment.findUnique({ where: { id: experimentId } });
  if (!exp) throw new NotFoundError(`experiment ${experimentId} not found`);
  const events = await prisma.rawEvent.findMany({
    where: { experimentId },
    orderBy: { occurredAt: 'asc' },
    take: limit,
    include: { processed: true },
  });
  return events.map((e) => ({
    event_id: e.eventId,
    event_type: e.eventType,
    occurred_at: e.occurredAt,
    received_at: e.receivedAt,
    processing_status: e.processingStatus,
    processed_at: e.processed?.processedAt ?? null,
    payload: e.payloadJson,
  }));
}

export async function getSummary(experimentId: string) {
  const redis = getRedis();
  const key = summaryKey(experimentId);
  const cached = await redis.get(key);
  if (cached) {
    cacheHitsTotal.inc({ cache: 'experiment_summary' });
    return { source: 'cache' as const, summary: JSON.parse(cached) };
  }
  cacheMissesTotal.inc({ cache: 'experiment_summary' });
  const summary = await prisma.experimentSummary.findUnique({ where: { experimentId } });
  if (!summary) throw new NotFoundError(`summary for ${experimentId} not found`);
  await redis.set(key, JSON.stringify(summary), 'EX', config.redisSummaryTtlSeconds);
  return { source: 'db' as const, summary };
}

export async function getBatch(batchId: string) {
  const batch = await prisma.ingestionBatch.findUnique({ where: { id: batchId } });
  if (!batch) throw new NotFoundError(`batch ${batchId} not found`);
  const counts = await prisma.rawEvent.groupBy({
    by: ['processingStatus'],
    where: { batchId },
    _count: { _all: true },
  });
  const byStatus: Record<string, number> = {};
  for (const c of counts) byStatus[c.processingStatus] = c._count._all;
  return {
    id: batch.id,
    source: batch.source,
    batch_size: batch.batchSize,
    status: batch.status,
    received_at: batch.receivedAt,
    processed_at: batch.processedAt,
    failed_count: batch.failedCount,
    metadata: batch.metadataJson,
    counts_by_status: byStatus,
  };
}
