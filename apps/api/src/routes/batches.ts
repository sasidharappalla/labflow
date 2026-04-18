import { Router } from 'express';
import { getBatch } from '../services/queries';
import { replayBatch } from '../services/replay';
import { apiKey } from '../middleware/apiKey';

export const batchesRouter = Router();

batchesRouter.get('/batches/:batchId', async (req, res, next) => {
  try {
    res.json(await getBatch(req.params.batchId));
  } catch (err) {
    next(err);
  }
});

batchesRouter.post('/batches/:batchId/replay', apiKey, async (req, res, next) => {
  try {
    const result = await replayBatch(req.params.batchId);
    res.status(202).json(result);
  } catch (err) {
    next(err);
  }
});
