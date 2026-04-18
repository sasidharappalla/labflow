import { createKafka, makeProducer, pingKafka } from '@labflow/shared';
import type { Producer } from 'kafkajs';

const kafka = createKafka();
let producerPromise: Promise<Producer> | null = null;

export function getKafka() {
  return kafka;
}

export async function getProducer(): Promise<Producer> {
  if (!producerPromise) {
    producerPromise = makeProducer(kafka);
  }
  return producerPromise;
}

export async function disconnectProducer(): Promise<void> {
  if (!producerPromise) return;
  const producer = await producerPromise;
  await producer.disconnect().catch(() => undefined);
  producerPromise = null;
}

export async function kafkaHealthy(): Promise<boolean> {
  try {
    return await pingKafka(kafka);
  } catch {
    return false;
  }
}
