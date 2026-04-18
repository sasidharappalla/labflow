import 'dotenv/config';

function num(name: string, def: number): number {
  const v = process.env[name];
  if (!v) return def;
  const n = Number(v);
  if (Number.isNaN(n)) throw new Error(`env ${name} must be a number`);
  return n;
}

export const config = {
  metricsPort: num('PROCESSOR_METRICS_PORT', 3100),
  groupId: process.env.KAFKA_GROUP_PROCESSOR ?? 'labflow-processor',
  maxRetries: num('PROCESSOR_MAX_RETRIES', 3),
  redisSummaryTtlSeconds: num('REDIS_SUMMARY_TTL_SECONDS', 600),
  processorVersion: num('PROCESSOR_VERSION', 1),
};
