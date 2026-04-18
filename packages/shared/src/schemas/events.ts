import { z } from 'zod';
import { EVENT_TYPES } from '../constants/eventTypes';

const isoDate = z
  .string()
  .refine((s) => !Number.isNaN(Date.parse(s)), { message: 'must be ISO-8601 date' });

const experimentStartedPayload = z.object({
  operator: z.string().min(1),
  project_id: z.string().min(1),
  metadata: z.record(z.unknown()).optional(),
});

const sampleRecordedPayload = z.object({
  sample_id: z.string().min(1),
  sample_type: z.string().min(1),
  sequence_number: z.number().int().nonnegative(),
});

const metricCapturedPayload = z.object({
  metric_name: z.string().min(1),
  metric_value: z.number(),
  unit: z.string().min(1),
});

const anomalyDetectedPayload = z.object({
  anomaly_type: z.string().min(1),
  severity: z.enum(['LOW', 'MEDIUM', 'HIGH', 'CRITICAL']),
  message: z.string().min(1),
});

const experimentCompletedPayload = z.object({
  outcome: z.enum(['SUCCESS', 'PARTIAL', 'FAILURE']),
  duration_seconds: z.number().nonnegative(),
});

const baseEvent = z.object({
  event_id: z.string().uuid(),
  experiment_id: z.string().min(1),
  occurred_at: isoDate,
  idempotency_key: z.string().min(1).optional(),
});

export const eventSchema = z.discriminatedUnion('event_type', [
  baseEvent.extend({
    event_type: z.literal('EXPERIMENT_STARTED'),
    payload: experimentStartedPayload,
  }),
  baseEvent.extend({
    event_type: z.literal('SAMPLE_RECORDED'),
    payload: sampleRecordedPayload,
  }),
  baseEvent.extend({
    event_type: z.literal('METRIC_CAPTURED'),
    payload: metricCapturedPayload,
  }),
  baseEvent.extend({
    event_type: z.literal('ANOMALY_DETECTED'),
    payload: anomalyDetectedPayload,
  }),
  baseEvent.extend({
    event_type: z.literal('EXPERIMENT_COMPLETED'),
    payload: experimentCompletedPayload,
  }),
]);

export type IngestionEvent = z.infer<typeof eventSchema>;

export const batchSchema = z.object({
  source: z.string().min(1),
  batch_id: z.string().uuid().optional(),
  events: z.array(z.unknown()).min(1).max(1000),
});

export type BatchInput = z.infer<typeof batchSchema>;

export type EventValidationResult =
  | { ok: true; event: IngestionEvent }
  | { ok: false; reason: string; raw: unknown };

export function validateEvent(input: unknown): EventValidationResult {
  const parsed = eventSchema.safeParse(input);
  if (parsed.success) return { ok: true, event: parsed.data };
  const reason = parsed.error.issues
    .map((i) => `${i.path.join('.') || '<root>'}: ${i.message}`)
    .join('; ');
  return { ok: false, reason, raw: input };
}

export const allowedEventTypes = new Set<string>(EVENT_TYPES);
