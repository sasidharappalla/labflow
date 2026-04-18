export interface RetryPolicy {
  maxAttempts: number;
  baseDelayMs: number;
  maxDelayMs: number;
}

export const defaultPolicy: RetryPolicy = {
  maxAttempts: Number(process.env.PROCESSOR_MAX_RETRIES ?? 3),
  baseDelayMs: 100,
  maxDelayMs: 5_000,
};

export function backoffMs(attempt: number, policy: RetryPolicy = defaultPolicy): number {
  const exp = Math.min(policy.maxDelayMs, policy.baseDelayMs * 2 ** Math.max(0, attempt - 1));
  // 20% jitter
  const jitter = exp * 0.2 * Math.random();
  return Math.round(exp - exp * 0.1 + jitter);
}

export async function withRetries<T>(
  attempt: () => Promise<T>,
  classify: (err: unknown) => 'retryable' | 'permanent',
  policy: RetryPolicy = defaultPolicy,
): Promise<{ value: T; attempts: number } | { error: unknown; attempts: number; classification: 'retryable' | 'permanent' }> {
  let lastError: unknown;
  for (let i = 1; i <= policy.maxAttempts; i++) {
    try {
      const value = await attempt();
      return { value, attempts: i };
    } catch (err) {
      lastError = err;
      const classification = classify(err);
      if (classification === 'permanent') {
        return { error: err, attempts: i, classification };
      }
      if (i < policy.maxAttempts) {
        await new Promise((r) => setTimeout(r, backoffMs(i, policy)));
      }
    }
  }
  return { error: lastError, attempts: policy.maxAttempts, classification: 'retryable' };
}
