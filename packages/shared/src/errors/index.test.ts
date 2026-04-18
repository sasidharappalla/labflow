import { describe, it, expect } from 'vitest';
import { AppError, ValidationError, NotFoundError, RetryableProcessingError } from './index';

describe('error taxonomy', () => {
  it('AppError carries code and httpStatus', () => {
    const err = new AppError('boom', { code: 'X', httpStatus: 418 });
    expect(err.code).toBe('X');
    expect(err.httpStatus).toBe(418);
    expect(err).toBeInstanceOf(Error);
  });

  it('ValidationError defaults to 400', () => {
    const err = new ValidationError('bad input');
    expect(err.httpStatus).toBe(400);
    expect(err.code).toBe('VALIDATION_ERROR');
  });

  it('NotFoundError defaults to 404', () => {
    expect(new NotFoundError('nope').httpStatus).toBe(404);
  });

  it('RetryableProcessingError is distinct from non-retryable', () => {
    const e = new RetryableProcessingError('try again');
    expect(e.code).toBe('RETRYABLE_PROCESSING_ERROR');
  });
});
