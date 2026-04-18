import { describe, it, expect, vi, beforeEach } from 'vitest';
import express from 'express';
import request from 'supertest';

vi.mock('../lib/prisma', () => ({
  prisma: { $queryRaw: vi.fn(async () => [{ ok: 1 }]) },
}));
vi.mock('../lib/kafka', () => ({
  kafkaHealthy: vi.fn(async () => true),
  getProducer: vi.fn(),
  disconnectProducer: vi.fn(),
}));
vi.mock('@labflow/shared', async (orig) => {
  const mod = (await orig()) as Record<string, unknown>;
  return {
    ...mod,
    pingRedis: vi.fn(async () => true),
  };
});

import { healthRouter } from './health';

function app() {
  const a = express();
  a.use(healthRouter);
  return a;
}

beforeEach(() => vi.clearAllMocks());

describe('health routes', () => {
  it('GET /health returns ok', async () => {
    const res = await request(app()).get('/health');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ok');
  });

  it('GET /ready returns 200 when all checks pass', async () => {
    const res = await request(app()).get('/ready');
    expect(res.status).toBe(200);
    expect(res.body.ready).toBe(true);
  });

  it('GET /metrics returns prometheus output', async () => {
    const res = await request(app()).get('/metrics');
    expect(res.status).toBe(200);
    expect(res.text).toContain('labflow_');
  });
});
