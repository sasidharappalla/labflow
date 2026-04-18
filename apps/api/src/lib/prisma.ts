import { PrismaClient } from '@prisma/client';

declare global {
  // eslint-disable-next-line no-var
  var __labflow_prisma: PrismaClient | undefined;
}

export const prisma: PrismaClient =
  global.__labflow_prisma ??
  new PrismaClient({
    log: process.env.NODE_ENV === 'development' ? ['warn', 'error'] : ['error'],
  });

if (process.env.NODE_ENV !== 'production') {
  global.__labflow_prisma = prisma;
}
