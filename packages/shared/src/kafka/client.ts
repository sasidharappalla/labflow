import { Kafka, type KafkaConfig, type Producer, type Consumer, type ConsumerConfig } from 'kafkajs';

export interface KafkaEnv {
  brokers: string[];
  clientId: string;
}

export function readKafkaEnv(): KafkaEnv {
  const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092')
    .split(',')
    .map((b) => b.trim())
    .filter(Boolean);
  return {
    brokers,
    clientId: process.env.KAFKA_CLIENT_ID ?? 'labflow',
  };
}

export function createKafka(extra: Partial<KafkaConfig> = {}): Kafka {
  const env = readKafkaEnv();
  return new Kafka({
    clientId: env.clientId,
    brokers: env.brokers,
    retry: { retries: 5, initialRetryTime: 200 },
    ...extra,
  });
}

export async function makeProducer(kafka: Kafka): Promise<Producer> {
  const producer = kafka.producer({ allowAutoTopicCreation: true, idempotent: false });
  await producer.connect();
  return producer;
}

export async function makeConsumer(
  kafka: Kafka,
  groupId: string,
  extra: Partial<ConsumerConfig> = {},
): Promise<Consumer> {
  const consumer = kafka.consumer({
    groupId,
    sessionTimeout: 30_000,
    heartbeatInterval: 3_000,
    allowAutoTopicCreation: true,
    ...extra,
  });
  await consumer.connect();
  return consumer;
}

export async function pingKafka(kafka: Kafka): Promise<boolean> {
  const admin = kafka.admin();
  try {
    await admin.connect();
    await admin.listTopics();
    return true;
  } finally {
    await admin.disconnect().catch(() => undefined);
  }
}
