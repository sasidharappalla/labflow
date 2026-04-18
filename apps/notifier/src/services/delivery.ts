import { RetryableProcessingError } from '@labflow/shared';
import { config } from '../config';

export interface DeliveryResult {
  destination: string;
  durationMs: number;
}

// Simulated delivery: random transient failures to exercise the retry pipeline.
// Anomalies marked CRITICAL always succeed so test/demo flows are predictable
// when we want to force a different fault injection.
export async function deliver(opts: {
  destination?: string;
  payload: { event_id: string; event_type: string; experiment_id: string; normalized: Record<string, unknown> };
  forceFailure?: boolean;
}): Promise<DeliveryResult> {
  const destination = opts.destination ?? config.destination;
  const start = Date.now();
  // simulate IO latency
  await new Promise((r) => setTimeout(r, Math.random() * 25));
  const shouldFail = opts.forceFailure || Math.random() < config.failureRate;
  if (shouldFail) {
    throw new RetryableProcessingError(
      `simulated downstream failure delivering ${opts.payload.event_id}`,
    );
  }
  return { destination, durationMs: Date.now() - start };
}
