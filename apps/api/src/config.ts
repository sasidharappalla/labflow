import 'dotenv/config';

function num(name: string, def: number): number {
  const v = process.env[name];
  if (!v) return def;
  const n = Number(v);
  if (Number.isNaN(n)) throw new Error(`env ${name} must be a number`);
  return n;
}

export const config = {
  port: num('API_PORT', 3000),
  bodyLimit: process.env.REQUEST_BODY_LIMIT ?? '1mb',
  rateLimitWindowMs: num('RATE_LIMIT_WINDOW_MS', 60_000),
  rateLimitMax: num('RATE_LIMIT_MAX', 300),
  redisSummaryTtlSeconds: num('REDIS_SUMMARY_TTL_SECONDS', 600),
  apiKey: process.env.API_KEY ?? null,
};
