export const TOPICS = {
  RAW: process.env.TOPIC_RAW ?? 'research.events.raw',
  PROCESSED: process.env.TOPIC_PROCESSED ?? 'research.events.processed',
  NOTIFICATIONS: process.env.TOPIC_NOTIFICATIONS ?? 'research.events.notifications',
  DLQ: process.env.TOPIC_DLQ ?? 'research.events.dlq',
} as const;

export type TopicName = (typeof TOPICS)[keyof typeof TOPICS];
