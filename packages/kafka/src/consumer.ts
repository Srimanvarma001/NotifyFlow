import { kafka } from "./client";
import type { KafkaNotifyMessage } from "@notifyflow/types";

export async function createConsumer(
  groupId: string,
  topic: string,
  handler: (msg: KafkaNotifyMessage) => Promise<void>
) {
  const consumer = kafka.consumer({ groupId });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const payload = JSON.parse(message.value.toString()) as KafkaNotifyMessage;
      await handler(payload);
    },
  });

  console.log(`[Consumer] Listening on topic: ${topic}`);
  return consumer;
}