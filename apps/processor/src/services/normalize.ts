import type { RawEventMessage } from '@labflow/shared';
import { NonRetryableProcessingError } from '@labflow/shared';

export interface NormalizedEvent {
  event_id: string;
  experiment_id: string;
  event_type: RawEventMessage['event_type'];
  occurred_at: string;
  normalized: Record<string, unknown>;
}

export function normalize(message: RawEventMessage): NormalizedEvent {
  const base = {
    event_id: message.event_id,
    experiment_id: message.experiment_id,
    event_type: message.event_type,
    occurred_at: message.occurred_at,
  } as const;
  const payload = message.payload as Record<string, unknown>;
  switch (message.event_type) {
    case 'EXPERIMENT_STARTED':
      return {
        ...base,
        normalized: {
          operator: String(payload.operator ?? ''),
          project_id: String(payload.project_id ?? ''),
          metadata: (payload.metadata as Record<string, unknown> | undefined) ?? {},
        },
      };
    case 'SAMPLE_RECORDED':
      return {
        ...base,
        normalized: {
          sample_id: String(payload.sample_id ?? ''),
          sample_type: String(payload.sample_type ?? ''),
          sequence_number: Number(payload.sequence_number ?? 0),
        },
      };
    case 'METRIC_CAPTURED':
      return {
        ...base,
        normalized: {
          metric_name: String(payload.metric_name ?? ''),
          metric_value: Number(payload.metric_value ?? 0),
          unit: String(payload.unit ?? ''),
        },
      };
    case 'ANOMALY_DETECTED':
      return {
        ...base,
        normalized: {
          anomaly_type: String(payload.anomaly_type ?? ''),
          severity: String(payload.severity ?? 'LOW').toUpperCase(),
          message: String(payload.message ?? ''),
        },
      };
    case 'EXPERIMENT_COMPLETED':
      return {
        ...base,
        normalized: {
          outcome: String(payload.outcome ?? 'SUCCESS').toUpperCase(),
          duration_seconds: Number(payload.duration_seconds ?? 0),
        },
      };
    default:
      throw new NonRetryableProcessingError(
        `unsupported event_type ${(message as { event_type: string }).event_type}`,
      );
  }
}
