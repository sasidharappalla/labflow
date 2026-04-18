import { buildApp, logger } from './app';
import { config } from './config';
import { disconnectProducer, getProducer } from './lib/kafka';
import { prisma } from './lib/prisma';
import { closeRedis, getRedis } from '@labflow/shared';
import { refreshDlqGauge } from './services/replay';

async function main(): Promise<void> {
  const app = buildApp();

  // warm clients so /ready reflects reality quickly
  await Promise.allSettled([getProducer(), prisma.$connect(), getRedis().ping()]);
  refreshDlqGauge().catch(() => undefined);

  const server = app.listen(config.port, () => {
    logger.info({ port: config.port }, 'api listening');
  });

  const shutdown = async (signal: string) => {
    logger.info({ signal }, 'shutting down');
    server.close();
    await Promise.allSettled([
      disconnectProducer(),
      prisma.$disconnect(),
      closeRedis(),
    ]);
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('unhandledRejection', (reason) => logger.error({ reason }, 'unhandledRejection'));
}

main().catch((err) => {
  logger.error({ err }, 'fatal startup error');
  process.exit(1);
});
