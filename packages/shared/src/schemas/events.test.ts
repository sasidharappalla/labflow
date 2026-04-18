import { describe, it, expect } from 'vitest';
import { validateEvent, batchSchema } from './events';
import { randomUUID } from 'node:crypto';

const goodEvent = (overrides: Partial<Record<string, unknown>> = {}) => ({
  event_id: randomUUID(),
  experiment_id: 'exp-1',
  event_type: 'METRIC_CAPTURED',
  occurred_at: new Date().toISOString(),
  payload: { metric_name: 'temp', metric_value: 42, unit: 'C' },
  ...overrides,
});

describe('validateEvent', () => {
  it('accepts a valid metric event', () => {
    const r = validateEvent(goodEvent());
    expect(r.ok).toBe(true);
  });

  it('rejects unknown event_type', () => {
    const r = validateEvent({ ...goodEvent(), event_type: 'NOPE' });
    expect(r.ok).toBe(false);
  });

  it('rejects bad uuid', () => {
    const r = validateEvent({ ...goodEvent(), event_id: 'not-a-uuid' });
    expect(r.ok).toBe(false);
  });

  it('rejects mismatched payload shape', () => {
    const r = validateEvent({
      ...goodEvent(),
      event_type: 'ANOMALY_DETECTED',
      payload: { wrong: true },
    });
    expect(r.ok).toBe(false);
  });
});

describe('batchSchema', () => {
  it('requires non-empty events array', () => {
    expect(batchSchema.safeParse({ source: 's', events: [] }).success).toBe(false);
  });
  it('accepts a minimal batch', () => {
    const parsed = batchSchema.safeParse({ source: 'lab-pc', events: [{}] });
    expect(parsed.success).toBe(true);
  });
});
