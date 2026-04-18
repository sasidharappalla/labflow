import express from 'express';
import { createKafka, createLogger, makeConsumer, makeProducer } from '@labflow/shared';
import { config } from './config';
import { prisma } from './lib/prisma';
import { registry } from './lib/metrics';
import { startProcessedConsumer } from './consumers/processedConsumer';

const log = createLogger('notifier');

async function main(): Promise<void> {
  const kafka = createKafka();
  const producer = await makeProducer(kafka);
  const consumer = await makeConsumer(kafka, config.groupId);

  await startProcessedConsumer(consumer, producer);

  const app = express();
  app.get('/health', (_req, res) => res.json({ status: 'ok', service: 'notifier' }));
  app.get('/metrics', async (_req, res) => {
    res.setHeader('Content-Type', registry.contentType);
    res.send(await registry.metrics());
  });
  const server = app.listen(config.metricsPort, () =>
    log.info({ port: config.metricsPort }, 'notifier metrics listening'),
  );

  const shutdown = async (signal: string) => {
    log.info({ signal }, 'shutting down notifier');
    server.close();
    await Promise.allSettled([
      consumer.disconnect(),
      producer.disconnect(),
      prisma.$disconnect(),
    ]);
    process.exit(0);
  };
  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((err) => {
  log.error({ err }, 'fatal startup error');
  process.exit(1);
});
