import { Router } from 'express';
import { prisma } from '../lib/prisma';
import { replayDeadLetter, refreshDlqGauge } from '../services/replay';
import { apiKey } from '../middleware/apiKey';

export const dlqRouter = Router();

dlqRouter.get('/dlq', async (req, res, next) => {
  try {
    const limit = Math.min(Math.max(parseInt(String(req.query.limit ?? '50'), 10) || 50, 1), 500);
    const topic = req.query.topic ? String(req.query.topic) : undefined;
    const since = req.query.since ? new Date(String(req.query.since)) : undefined;
    const includeReplayed = String(req.query.include_replayed ?? 'false') === 'true';

    const items = await prisma.deadLetterEvent.findMany({
      where: {
        ...(topic ? { originalTopic: topic } : {}),
        ...(since ? { firstFailedAt: { gte: since } } : {}),
        ...(includeReplayed ? {} : { replayedAt: null }),
      },
      orderBy: { lastFailedAt: 'desc' },
      take: limit,
    });
    await refreshDlqGauge();
    res.json({ count: items.length, items });
  } catch (err) {
    next(err);
  }
});

dlqRouter.post('/dlq/:deadLetterId/replay', apiKey, async (req, res, next) => {
  try {
    res.status(202).json(await replayDeadLetter(req.params.deadLetterId));
  } catch (err) {
    next(err);
  }
});
