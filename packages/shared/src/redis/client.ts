import IORedis, { type Redis } from 'ioredis';

let _client: Redis | null = null;

export function getRedis(): Redis {
  if (_client) return _client;
  const url = process.env.REDIS_URL ?? 'redis://localhost:6379';
  _client = new IORedis(url, {
    maxRetriesPerRequest: 3,
    enableReadyCheck: true,
    lazyConnect: false,
  });
  return _client;
}

export async function pingRedis(): Promise<boolean> {
  const client = getRedis();
  const pong = await client.ping();
  return pong === 'PONG';
}

export async function closeRedis(): Promise<void> {
  if (_client) {
    await _client.quit().catch(() => undefined);
    _client = null;
  }
}

export function summaryKey(experimentId: string): string {
  return `labflow:summary:${experimentId}`;
}
