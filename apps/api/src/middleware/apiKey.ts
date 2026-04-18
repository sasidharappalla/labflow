import type { Request, Response, NextFunction } from 'express';
import { config } from '../config';

export function apiKey(req: Request, res: Response, next: NextFunction): void {
  if (!config.apiKey) {
    next();
    return;
  }
  const key = req.header('x-api-key');
  if (key !== config.apiKey) {
    res.status(401).json({ error: 'UNAUTHORIZED', message: 'missing or invalid api key' });
    return;
  }
  next();
}
