import { describe, it, expect } from 'vitest';
import { normalize } from './normalize';
import { deriveDelta } from './summary';
import type { RawEventMessage } from '@labflow/shared';

const base = {
  event_id: '00000000-0000-0000-0000-000000000001',
  batch_id: 'b1',
  experiment_id: 'exp-1',
  occurred_at: '2026-04-18T00:00:00.000Z',
  received_at: '2026-04-18T00:00:00.500Z',
  source: 'test',
} as const;

describe('normalize', () => {
  it('coerces a metric event', () => {
    const msg: RawEventMessage = {
      ...base,
      event_type: 'METRIC_CAPTURED',
      payload: { metric_name: 'temp', metric_value: '7', unit: 'C' },
    };
    const n = normalize(msg);
    expect(n.normalized.metric_value).toBe(7);
    expect(n.normalized.metric_name).toBe('temp');
  });

  it('uppercases anomaly severity', () => {
    const msg: RawEventMessage = {
      ...base,
      event_type: 'ANOMALY_DETECTED',
      payload: { anomaly_type: 'spike', severity: 'high', message: 'x' },
    };
    expect(normalize(msg).normalized.severity).toBe('HIGH');
  });
});

describe('deriveDelta', () => {
  it('counts metrics and anomalies', () => {
    const metric = deriveDelta(
      normalize({
        ...base,
        event_type: 'METRIC_CAPTURED',
        payload: { metric_name: 'temp', metric_value: 1, unit: 'C' },
      }),
    );
    expect(metric.metricCountDelta).toBe(1);
    expect(metric.anomalyCountDelta).toBe(0);

    const anomaly = deriveDelta(
      normalize({
        ...base,
        event_type: 'ANOMALY_DETECTED',
        payload: { anomaly_type: 'spike', severity: 'HIGH', message: 'm' },
      }),
    );
    expect(anomaly.anomalyCountDelta).toBe(1);
  });

  it('experiment completion sets latestStatus', () => {
    const d = deriveDelta(
      normalize({
        ...base,
        event_type: 'EXPERIMENT_COMPLETED',
        payload: { outcome: 'SUCCESS', duration_seconds: 12 },
      }),
    );
    expect(d.latestStatus).toBe('COMPLETED');
  });
});
