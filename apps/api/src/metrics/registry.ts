import {
  Registry,
  collectDefaultMetrics,
  Counter,
  Histogram,
  Gauge,
} from 'prom-client';

export const registry = new Registry();
registry.setDefaultLabels({ app: 'labflow', service: 'api' });
collectDefaultMetrics({ register: registry, prefix: 'labflow_' });

export const httpRequestDuration = new Histogram({
  name: 'labflow_http_request_duration_seconds',
  help: 'HTTP request duration in seconds',
  labelNames: ['method', 'route', 'status_code'],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [registry],
});

export const httpRequestsTotal = new Counter({
  name: 'labflow_http_requests_total',
  help: 'Total HTTP requests',
  labelNames: ['method', 'route', 'status_code'],
  registers: [registry],
});

export const ingestedEventsTotal = new Counter({
  name: 'labflow_ingested_events_total',
  help: 'Events accepted at ingestion',
  labelNames: ['event_type', 'source'],
  registers: [registry],
});

export const rejectedEventsTotal = new Counter({
  name: 'labflow_rejected_events_total',
  help: 'Events rejected at ingestion',
  labelNames: ['reason'],
  registers: [registry],
});

export const replayRequestsTotal = new Counter({
  name: 'labflow_replay_requests_total',
  help: 'Replay requests issued',
  labelNames: ['kind', 'result'],
  registers: [registry],
});

export const dlqEventsTotal = new Gauge({
  name: 'labflow_dlq_events_total',
  help: 'Current DLQ size (snapshot)',
  registers: [registry],
});

export const cacheHitsTotal = new Counter({
  name: 'labflow_cache_hits_total',
  help: 'Cache hits',
  labelNames: ['cache'],
  registers: [registry],
});

export const cacheMissesTotal = new Counter({
  name: 'labflow_cache_misses_total',
  help: 'Cache misses',
  labelNames: ['cache'],
  registers: [registry],
});
