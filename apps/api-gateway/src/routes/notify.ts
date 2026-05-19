import { Router } from "express";
import { z } from "zod";
import { v4 as uuid } from "uuid";
import { authMiddleware, AuthRequest } from "../middleware/auth";
import { rateLimiter } from "../middleware/rateLimiter";
import { checkIdempotency, markIdempotency } from "../lib/idempotency";
import { publishNotification } from "@notifyflow/kafka";
import { prisma } from "@notifyflow/db";

export const notifyRouter = Router();

const NotifySchema = z.object({
  channel: z.enum(["email", "push", "inapp"]),
  idempotencyKey: z.string().min(1),
  data: z.object({
    title: z.string(),
    body: z.string(),
    email: z.string().email().optional(),
    fcmToken: z.string().optional(),
    imageUrl: z.string().url().optional(),
    actionUrl: z.string().url().optional(),
  }),
});

notifyRouter.post(
  "/",
  authMiddleware,
  rateLimiter,
  async (req: AuthRequest, res) => {
    const parsed = NotifySchema.safeParse(req.body);
    if (!parsed.success) {
      return res.status(400).json({ error: parsed.error.flatten() });
    }

    const { channel, idempotencyKey, data } = parsed.data;
    const userId = req.userId!;

    const isDuplicate = await checkIdempotency(idempotencyKey);
    if (isDuplicate) {
      return res.status(200).json({ message: "Duplicate request — already processed" });
    }

    const pref = await prisma.userPreference.findUnique({
      where: { userId_channel: { userId, channel } },
    });
    if (pref && !pref.enabled) {
      return res.status(200).json({ message: "User has opted out of this channel" });
    }

    const notification = await prisma.notification.create({
      data: {
        userId,
        channel,
        title: data.title,
        body: data.body,
        idempotencyKey,
        status: "pending",
      },
    });

    await markIdempotency(idempotencyKey);

    await publishNotification({
      notificationId: notification.id,
      userId,
      channel,
      idempotencyKey,
      data,
      createdAt: new Date().toISOString(),
      retryCount: 0,
    });

    return res.status(202).json({
      message: "Notification queued",
      notificationId: notification.id,
    });
  }
);