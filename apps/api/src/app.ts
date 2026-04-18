import express, { type Express } from 'express';
import helmet from 'helmet';
import cors from 'cors';
import rateLimit from 'express-rate-limit';
import pinoHttp from 'pino-http';
import { createLogger } from '@labflow/shared';
import { config } from './config';
import { requestId } from './middleware/requestId';
import { metricsMiddleware } from './middleware/metrics';
import { errorHandler, notFoundHandler } from './middleware/errorHandler';
import { healthRouter } from './routes/health';
import { eventsRouter } from './routes/events';
import { experimentsRouter } from './routes/experiments';
import { batchesRouter } from './routes/batches';
import { dlqRouter } from './routes/dlq';

export const logger = createLogger('api');

export function buildApp(): Express {
  const app = express();
  app.disable('x-powered-by');
  app.use(requestId);
  app.use(
    pinoHttp({
      logger,
      customProps: (req) => ({ request_id: (req as { id?: string }).id }),
      serializers: {
        req: (req) => ({ method: req.method, url: req.url, id: req.id }),
        res: (res) => ({ statusCode: res.statusCode }),
      },
    }),
  );
  app.use(helmet());
  app.use(cors());
  app.use(express.json({ limit: config.bodyLimit }));
  app.use(metricsMiddleware);

  app.use(
    '/api/v1/events',
    rateLimit({
      windowMs: config.rateLimitWindowMs,
      max: config.rateLimitMax,
      standardHeaders: true,
      legacyHeaders: false,
    }),
  );

  app.use(healthRouter);
  app.use('/api/v1', eventsRouter);
  app.use('/api/v1', experimentsRouter);
  app.use('/api/v1', batchesRouter);
  app.use('/api/v1', dlqRouter);

  app.use(notFoundHandler);
  app.use(errorHandler);
  return app;
}
