export class AppError extends Error {
  public readonly httpStatus: number;
  public readonly code: string;
  public readonly details?: unknown;

  constructor(message: string, opts: { code: string; httpStatus?: number; details?: unknown } = { code: 'INTERNAL_ERROR' }) {
    super(message);
    this.name = this.constructor.name;
    this.code = opts.code;
    this.httpStatus = opts.httpStatus ?? 500;
    this.details = opts.details;
  }
}

export class ValidationError extends AppError {
  constructor(message: string, details?: unknown) {
    super(message, { code: 'VALIDATION_ERROR', httpStatus: 400, details });
  }
}

export class NotFoundError extends AppError {
  constructor(message: string) {
    super(message, { code: 'NOT_FOUND', httpStatus: 404 });
  }
}

export class DependencyUnavailableError extends AppError {
  constructor(message: string, details?: unknown) {
    super(message, { code: 'DEPENDENCY_UNAVAILABLE', httpStatus: 503, details });
  }
}

export class RetryableProcessingError extends AppError {
  constructor(message: string, details?: unknown) {
    super(message, { code: 'RETRYABLE_PROCESSING_ERROR', httpStatus: 500, details });
  }
}

export class NonRetryableProcessingError extends AppError {
  constructor(message: string, details?: unknown) {
    super(message, { code: 'NON_RETRYABLE_PROCESSING_ERROR', httpStatus: 500, details });
  }
}
