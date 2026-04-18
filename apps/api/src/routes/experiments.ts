import { Router } from 'express';
import { getExperiment, getSummary, getTimeline } from '../services/queries';

export const experimentsRouter = Router();

experimentsRouter.get('/experiments/:experimentId', async (req, res, next) => {
  try {
    res.json(await getExperiment(req.params.experimentId));
  } catch (err) {
    next(err);
  }
});

experimentsRouter.get('/experiments/:experimentId/timeline', async (req, res, next) => {
  try {
    const limit = Math.min(Math.max(parseInt(String(req.query.limit ?? '200'), 10) || 200, 1), 1000);
    res.json(await getTimeline(req.params.experimentId, limit));
  } catch (err) {
    next(err);
  }
});

experimentsRouter.get('/experiments/:experimentId/summary', async (req, res, next) => {
  try {
    res.json(await getSummary(req.params.experimentId));
  } catch (err) {
    next(err);
  }
});
