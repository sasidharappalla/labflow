import 'dotenv/config';

function num(name: string, def: number): number {
  const v = process.env[name];
  if (!v) return def;
  const n = Number(v);
  if (Number.isNaN(n)) throw new Error(`env ${name} must be a number`);
  return n;
}

export const config = {
  metricsPort: num('NOTIFIER_METRICS_PORT', 3200),
  groupId: process.env.KAFKA_GROUP_NOTIFIER ?? 'labflow-notifier',
  maxRetries: num('NOTIFIER_MAX_RETRIES', 4),
  failureRate: Number(process.env.NOTIFIER_FAILURE_RATE ?? '0.15'),
  destination: process.env.NOTIFIER_DESTINATION ?? 'simulated://internal-ops',
};
