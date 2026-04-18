import type { Prisma, PrismaClient } from '@prisma/client';
import type { NormalizedEvent } from './normalize';

export interface SummaryDelta {
  totalEventsDelta: number;
  metricCountDelta: number;
  anomalyCountDelta: number;
  latestStatus?: string;
  lastEventAt: Date;
  summaryPatch: Record<string, unknown>;
}

export function deriveDelta(event: NormalizedEvent): SummaryDelta {
  const lastEventAt = new Date(event.occurred_at);
  const base: SummaryDelta = {
    totalEventsDelta: 1,
    metricCountDelta: 0,
    anomalyCountDelta: 0,
    lastEventAt,
    summaryPatch: {},
  };
  switch (event.event_type) {
    case 'EXPERIMENT_STARTED':
      return {
        ...base,
        latestStatus: 'RUNNING',
        summaryPatch: { last_started_at: event.occurred_at, operator: event.normalized.operator },
      };
    case 'METRIC_CAPTURED':
      return {
        ...base,
        metricCountDelta: 1,
        summaryPatch: {
          last_metric: {
            name: event.normalized.metric_name,
            value: event.normalized.metric_value,
            unit: event.normalized.unit,
          },
        },
      };
    case 'ANOMALY_DETECTED':
      return {
        ...base,
        anomalyCountDelta: 1,
        summaryPatch: {
          last_anomaly: {
            type: event.normalized.anomaly_type,
            severity: event.normalized.severity,
            message: event.normalized.message,
          },
        },
      };
    case 'EXPERIMENT_COMPLETED':
      return {
        ...base,
        latestStatus: event.normalized.outcome === 'FAILURE' ? 'FAILED' : 'COMPLETED',
        summaryPatch: {
          last_outcome: event.normalized.outcome,
          duration_seconds: event.normalized.duration_seconds,
        },
      };
    default:
      return base;
  }
}

export async function applySummary(
  tx: Prisma.TransactionClient | PrismaClient,
  experimentId: string,
  delta: SummaryDelta,
): Promise<void> {
  const existing = await tx.experimentSummary.findUnique({ where: { experimentId } });
  const mergedSummaryJson = {
    ...((existing?.summaryJson as Record<string, unknown> | null) ?? {}),
    ...delta.summaryPatch,
  };
  await tx.experimentSummary.upsert({
    where: { experimentId },
    create: {
      experimentId,
      latestStatus: delta.latestStatus ?? 'RUNNING',
      totalEvents: delta.totalEventsDelta,
      metricCount: delta.metricCountDelta,
      anomalyCount: delta.anomalyCountDelta,
      lastEventAt: delta.lastEventAt,
      summaryJson: mergedSummaryJson,
    },
    update: {
      latestStatus: delta.latestStatus ?? existing?.latestStatus ?? 'RUNNING',
      totalEvents: { increment: delta.totalEventsDelta },
      metricCount: { increment: delta.metricCountDelta },
      anomalyCount: { increment: delta.anomalyCountDelta },
      lastEventAt: delta.lastEventAt,
      lastProcessedAt: new Date(),
      summaryJson: mergedSummaryJson,
    },
  });
  if (delta.latestStatus) {
    await tx.experiment.update({
      where: { id: experimentId },
      data: { status: delta.latestStatus },
    });
  }
}
