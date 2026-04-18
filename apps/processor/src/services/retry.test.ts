import { describe, it, expect } from 'vitest';
import { backoffMs, withRetries } from './retry';
import { NonRetryableProcessingError } from '@labflow/shared';

describe('backoffMs', () => {
  it('grows roughly exponentially and is capped', () => {
    const policy = { maxAttempts: 5, baseDelayMs: 100, maxDelayMs: 1000 };
    expect(backoffMs(1, policy)).toBeLessThanOrEqual(150);
    expect(backoffMs(10, policy)).toBeLessThanOrEqual(1200);
  });
});

describe('withRetries', () => {
  it('returns success quickly on first attempt', async () => {
    const r = await withRetries(async () => 42, () => 'retryable');
    expect('value' in r && r.value).toBe(42);
  });

  it('stops immediately on permanent error', async () => {
    let calls = 0;
    const r = await withRetries(
      async () => {
        calls++;
        throw new NonRetryableProcessingError('bad');
      },
      (err) => (err instanceof NonRetryableProcessingError ? 'permanent' : 'retryable'),
      { maxAttempts: 5, baseDelayMs: 1, maxDelayMs: 2 },
    );
    expect(calls).toBe(1);
    expect('error' in r).toBe(true);
  });

  it('retries on transient errors up to maxAttempts', async () => {
    let calls = 0;
    const r = await withRetries(
      async () => {
        calls++;
        throw new Error('flaky');
      },
      () => 'retryable',
      { maxAttempts: 3, baseDelayMs: 1, maxDelayMs: 2 },
    );
    expect(calls).toBe(3);
    expect('error' in r && r.attempts).toBe(3);
  });
});
