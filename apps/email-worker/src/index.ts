import dotenv from "dotenv";
dotenv.config();

import { Resend } from "resend";
import { createConsumer, publishToDLQ, TOPICS } from "@notifyflow/kafka";
import { prisma } from "@notifyflow/db";
import type { KafkaNotifyMessage } from "@notifyflow/types";

const resend = new Resend(process.env.RESEND_API_KEY!);

const MAX_RETRIES = 3;

async function handleEmail(msg: KafkaNotifyMessage) {
  const { notificationId, data, retryCount } = msg;

  try {
    await resend.emails.send({
      from: "notify@yourdomain.com",
      to: data.email!,
      subject: data.title,
      html: `<p>${data.body}</p>`,
    });

    await prisma.notification.update({
      where: { id: notificationId },
      data: { status: "delivered", deliveredAt: new Date() },
    });

    console.log(`[Email Worker] Delivered: ${notificationId}`);
  } catch (err: any) {
    const nextRetry = retryCount + 1;

    if (nextRetry >= MAX_RETRIES) {
      await publishToDLQ(msg, err.message);
      await prisma.notification.update({
        where: { id: notificationId },
        data: { status: "failed", failureReason: err.message },
      });
      console.error(`[Email Worker] Failed after ${MAX_RETRIES} attempts: ${notificationId}`);
    } else {
      const delay = Math.pow(4, nextRetry) * 1000;
      await new Promise(resolve => setTimeout(resolve, delay));

      const { publishNotification } = await import("@notifyflow/kafka");
      await publishNotification({ ...msg, retryCount: nextRetry });

      await prisma.notification.update({
        where: { id: notificationId },
        data: { retryCount: nextRetry },
      });
    }
  }
}

createConsumer("email-worker-group", TOPICS.EMAIL, handleEmail)
  .then(() => console.log("[Email Worker] Started"))
  .catch(console.error);