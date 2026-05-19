import dotenv from "dotenv";
dotenv.config();

import { createConsumer, TOPICS } from "@notifyflow/kafka";
import type { KafkaNotifyMessage } from "@notifyflow/types";

async function handleDLQ(msg: KafkaNotifyMessage & { failureReason?: string }) {
  console.error("[DLQ Monitor] Dead notification:", {
    id: msg.notificationId,
    userId: msg.userId,
    channel: msg.channel,
    reason: msg.failureReason,
    retryCount: msg.retryCount,
    createdAt: msg.createdAt,
  });
}

createConsumer("dlq-monitor-group", TOPICS.DLQ, handleDLQ)
  .then(() => console.log("[DLQ Monitor] Watching dead-letter queue"))
  .catch(console.error);