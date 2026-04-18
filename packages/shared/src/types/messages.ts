import type { IngestionEvent } from '../schemas/events';

export interface RawEventMessage {
  event_id: string;
  batch_id: string;
  experiment_id: string;
  event_type: IngestionEvent['event_type'];
  occurred_at: string;
  received_at: string;
  source: string;
  payload: unknown;
}

export interface ProcessedEventMessage {
  event_id: string;
  experiment_id: string;
  event_type: IngestionEvent['event_type'];
  processed_at: string;
  processor_version: number;
  normalized: Record<string, unknown>;
}

export interface DlqMessage {
  event_id: string;
  original_topic: string;
  reason: string;
  payload: unknown;
  failed_at: string;
}
