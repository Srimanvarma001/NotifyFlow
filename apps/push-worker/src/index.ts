import dotenv from "dotenv";
dotenv.config();

import * as admin from "firebase-admin";
import { createConsumer, publishToDLQ, TOPICS } from "@notifyflow/kafka";
import { prisma } from "@notifyflow/db";
import type { KafkaNotifyMessage } from "@notifyflow/types";

admin.initializeApp({
  credential: admin.credential.cert(JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT!)),
});

const MAX_RETRIES = 3;

async function handlePush(msg: KafkaNotifyMessage) {
  const { notificationId, data, retryCount } = msg;

  try {
    await admin.messaging().send({
      token: data.fcmToken!,
      notification: { title: data.title, body: data.body, imageUrl: data.imageUrl },
      webpush: data.actionUrl
        ? { fcmOptions: { link: data.actionUrl } }
        : undefined,
    });

    await prisma.notification.update({
      where: { id: notificationId },
      data: { status: "delivered", deliveredAt: new Date() },
    });

    console.log(`[Push Worker] Delivered: ${notificationId}`);
  } catch (err: any) {
    const nextRetry = retryCount + 1;

    if (nextRetry >= MAX_RETRIES) {
      await publishToDLQ(msg, err.message);
      await prisma.notification.update({
        where: { id: notificationId },
        data: { status: "failed", failureReason: err.message },
      });
    } else {
      const delay = Math.pow(4, nextRetry) * 1000;
      await new Promise(resolve => setTimeout(resolve, delay));
      const { publishNotification } = await import("@notifyflow/kafka");
      await publishNotification({ ...msg, retryCount: nextRetry });
    }
  }
}

createConsumer("push-worker-group", TOPICS.PUSH, handlePush)
  .then(() => console.log("[Push Worker] Started"))
  .catch(console.error);