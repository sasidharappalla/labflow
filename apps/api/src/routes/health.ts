import { Router } from 'express';
import { prisma } from '../lib/prisma';
import { kafkaHealthy } from '../lib/kafka';
import { pingRedis } from '@labflow/shared';
import { registry } from '../metrics/registry';

export const healthRouter = Router();

healthRouter.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: 'api', uptime_s: process.uptime() });
});

healthRouter.get('/ready', async (_req, res) => {
  const checks = await Promise.allSettled([
    prisma.$queryRaw`SELECT 1`,
    pingRedis(),
    kafkaHealthy(),
  ]);
  const [db, redis, kafka] = checks;
  const result = {
    db: db.status === 'fulfilled',
    redis: redis.status === 'fulfilled' && redis.value === true,
    kafka: kafka.status === 'fulfilled' && kafka.value === true,
  };
  const ready = Object.values(result).every(Boolean);
  res.status(ready ? 200 : 503).json({ ready, checks: result });
});

healthRouter.get('/metrics', async (_req, res) => {
  res.setHeader('Content-Type', registry.contentType);
  res.send(await registry.metrics());
});
