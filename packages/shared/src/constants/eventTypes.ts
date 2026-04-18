export const EVENT_TYPES = [
  'EXPERIMENT_STARTED',
  'SAMPLE_RECORDED',
  'METRIC_CAPTURED',
  'ANOMALY_DETECTED',
  'EXPERIMENT_COMPLETED',
] as const;

export type EventType = (typeof EVENT_TYPES)[number];

export const EXPERIMENT_STATUS = ['PENDING', 'RUNNING', 'COMPLETED', 'FAILED'] as const;
export type ExperimentStatus = (typeof EXPERIMENT_STATUS)[number];

export const PROCESSING_STATUS = ['PENDING', 'PROCESSED', 'FAILED', 'DLQ'] as const;
export type ProcessingStatus = (typeof PROCESSING_STATUS)[number];

export const BATCH_STATUS = ['RECEIVED', 'PARTIAL', 'ACCEPTED', 'REJECTED'] as const;
export type BatchStatus = (typeof BATCH_STATUS)[number];
