import { Registry, collectDefaultMetrics, Counter, Histogram } from 'prom-client';

export const registry = new Registry();
registry.setDefaultLabels({ app: 'labflow', service: 'processor' });
collectDefaultMetrics({ register: registry, prefix: 'labflow_' });

export const processedEventsTotal = new Counter({
  name: 'labflow_processed_events_total',
  help: 'Events processed successfully',
  labelNames: ['event_type'],
  registers: [registry],
});

export const duplicateEventsTotal = new Counter({
  name: 'labflow_duplicate_events_total',
  help: 'Duplicate events skipped by processor',
  labelNames: ['event_type'],
  registers: [registry],
});

export const processingErrorsTotal = new Counter({
  name: 'labflow_processing_errors_total',
  help: 'Errors encountered during processing',
  labelNames: ['event_type', 'kind'],
  registers: [registry],
});

export const dlqEventsProducedTotal = new Counter({
  name: 'labflow_dlq_events_total',
  help: 'Events sent to DLQ from processor',
  labelNames: ['event_type', 'origin_topic'],
  registers: [registry],
});

export const cacheRefreshTotal = new Counter({
  name: 'labflow_cache_refresh_total',
  help: 'Cache refresh operations',
  labelNames: ['cache', 'kind'],
  registers: [registry],
});

export const processingDuration = new Histogram({
  name: 'labflow_processing_duration_seconds',
  help: 'Processor handler duration (s)',
  labelNames: ['event_type'],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [registry],
});
