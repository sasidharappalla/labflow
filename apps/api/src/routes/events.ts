import { Router } from 'express';
import { batchSchema } from '@labflow/shared';
import { ingestBatch } from '../services/ingestion';
import { apiKey } from '../middleware/apiKey';

export const eventsRouter = Router();

eventsRouter.post('/events/batch', apiKey, async (req, res, next) => {
  try {
    const parsed = batchSchema.parse(req.body);
    const result = await ingestBatch(parsed);
    const status = result.status === 'REJECTED' ? 422 : 202;
    res.status(status).json(result);
  } catch (err) {
    next(err);
  }
});
