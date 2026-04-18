import { Registry, collectDefaultMetrics, Counter, Histogram } from 'prom-client';

export const registry = new Registry();
registry.setDefaultLabels({ app: 'labflow', service: 'notifier' });
collectDefaultMetrics({ register: registry, prefix: 'labflow_' });

export const notificationAttemptsTotal = new Counter({
  name: 'labflow_notification_attempts_total',
  help: 'Notification delivery attempts',
  labelNames: ['destination', 'result'],
  registers: [registry],
});

export const notificationFailuresTotal = new Counter({
  name: 'labflow_notification_failures_total',
  help: 'Notification delivery failures (after exhaustion)',
  labelNames: ['destination'],
  registers: [registry],
});

export const dlqEventsProducedTotal = new Counter({
  name: 'labflow_dlq_events_total',
  help: 'Events sent to DLQ from notifier',
  labelNames: ['event_type', 'origin_topic'],
  registers: [registry],
});

export const notificationDuration = new Histogram({
  name: 'labflow_notification_duration_seconds',
  help: 'Notification round-trip duration',
  labelNames: ['destination', 'result'],
  buckets: [0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5],
  registers: [registry],
});
