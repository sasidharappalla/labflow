import { PrismaClient } from '@prisma/client';

declare global {
  // eslint-disable-next-line no-var
  var __labflow_notifier_prisma: PrismaClient | undefined;
}

export const prisma: PrismaClient =
  global.__labflow_notifier_prisma ?? new PrismaClient({ log: ['error'] });

if (process.env.NODE_ENV !== 'production') {
  global.__labflow_notifier_prisma = prisma;
}
