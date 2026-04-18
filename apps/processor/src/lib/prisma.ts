import { PrismaClient } from '@prisma/client';

declare global {
  // eslint-disable-next-line no-var
  var __labflow_processor_prisma: PrismaClient | undefined;
}

export const prisma: PrismaClient =
  global.__labflow_processor_prisma ?? new PrismaClient({ log: ['error'] });

if (process.env.NODE_ENV !== 'production') {
  global.__labflow_processor_prisma = prisma;
}
