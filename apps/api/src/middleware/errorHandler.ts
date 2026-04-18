import type { Request, Response, NextFunction } from 'express';
import { AppError } from '@labflow/shared';
import { ZodError } from 'zod';

// eslint-disable-next-line @typescript-eslint/no-unused-vars
export function errorHandler(err: unknown, req: Request, res: Response, _next: NextFunction): void {
  const reqWithId = req as Request & { id?: string; log?: { error: (...a: unknown[]) => void } };
  if (err instanceof ZodError) {
    res.status(400).json({
      error: 'VALIDATION_ERROR',
      message: 'invalid request body',
      details: err.issues,
      request_id: reqWithId.id,
    });
    return;
  }
  if (err instanceof AppError) {
    res.status(err.httpStatus).json({
      error: err.code,
      message: err.message,
      details: err.details,
      request_id: reqWithId.id,
    });
    return;
  }
  reqWithId.log?.error({ err }, 'unhandled error');
  res.status(500).json({
    error: 'INTERNAL_ERROR',
    message: 'unexpected error',
    request_id: reqWithId.id,
  });
}

export function notFoundHandler(req: Request, res: Response): void {
  res.status(404).json({
    error: 'NOT_FOUND',
    message: `route ${req.method} ${req.originalUrl} not found`,
  });
}
