import { kafka, TOPICS } from "./client";
import type { NotificationChannel, KafkaNotifyMessage } from "@notifyflow/types";

const producer = kafka.producer();
let connected = false;

export async function connectProducer() {
  if (!connected) {
    await producer.connect();
    connected = true;
  }
}

const TOPIC_MAP: Record<NotificationChannel, string> = {
  email: TOPICS.EMAIL,
  push:  TOPICS.PUSH,
  inapp: TOPICS.INAPP,
};

export async function publishNotification(msg: KafkaNotifyMessage) {
  await connectProducer();
  const topic = TOPIC_MAP[msg.channel];
  await producer.send({
    topic,
    messages: [{ key: msg.userId, value: JSON.stringify(msg) }],
  });
}

export async function publishToDLQ(msg: KafkaNotifyMessage, reason: string) {
  await connectProducer();
  await producer.send({
    topic: TOPICS.DLQ,
    messages: [{ key: msg.notificationId, value: JSON.stringify({ ...msg, failureReason: reason }) }],
  });
}