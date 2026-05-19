import { Kafka } from "kafkajs";

export const kafka = new Kafka({
  clientId: "notifyflow",
  brokers: [process.env.KAFKA_BROKER ?? "localhost:9092"],
  retry: { retries: 5 },
});

export const TOPICS = {
  EMAIL:  "notif.email",
  PUSH:   "notif.push",
  INAPP:  "notif.inapp",
  DLQ:    "notif.dlq",
} as const;