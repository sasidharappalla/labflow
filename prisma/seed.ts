import { PrismaClient } from '@prisma/client';
import { randomUUID } from 'node:crypto';

const prisma = new PrismaClient();

async function main(): Promise<void> {
  const projectA = await prisma.project.upsert({
    where: { id: '11111111-1111-1111-1111-111111111111' },
    create: {
      id: '11111111-1111-1111-1111-111111111111',
      name: 'Photonics-2026',
      owner: 'lab-a',
    },
    update: {},
  });

  const projectB = await prisma.project.upsert({
    where: { id: '22222222-2222-2222-2222-222222222222' },
    create: {
      id: '22222222-2222-2222-2222-222222222222',
      name: 'CryoChem',
      owner: 'lab-b',
    },
    update: {},
  });

  const experimentIds = [
    'aaaaaaaa-0000-0000-0000-000000000001',
    'aaaaaaaa-0000-0000-0000-000000000002',
    'bbbbbbbb-0000-0000-0000-000000000001',
    'bbbbbbbb-0000-0000-0000-000000000002',
  ];

  for (const [i, id] of experimentIds.entries()) {
    await prisma.experiment.upsert({
      where: { id },
      create: {
        id,
        projectId: i < 2 ? projectA.id : projectB.id,
        status: 'PENDING',
        sourceSystem: 'seed',
      },
      update: {},
    });
  }

  console.log('seed complete', {
    projects: [projectA.id, projectB.id],
    experiments: experimentIds,
    sample_event_id: randomUUID(),
  });
}

main()
  .catch((err) => {
    console.error(err);
    process.exit(1);
  })
  .finally(() => prisma.$disconnect());
