import { Router } from "express";
import { prisma } from "@notifyflow/db";
import { authMiddleware, AuthRequest } from "../middleware/auth";

export const statusRouter = Router();

statusRouter.get("/:id", authMiddleware, async (req: AuthRequest, res) => {
  const notification = await prisma.notification.findUnique({
    where: { id: req.params.id },
  });

  if (!notification || notification.userId !== req.userId) {
    return res.status(404).json({ error: "Not found" });
  }

  return res.json(notification);
});

statusRouter.get("/", authMiddleware, async (req: AuthRequest, res) => {
  const { channel, status, limit = "20", offset = "0" } = req.query;

  const notifications = await prisma.notification.findMany({
    where: {
      userId: req.userId,
      ...(channel ? { channel: String(channel) } : {}),
      ...(status  ? { status: String(status) }   : {}),
    },
    orderBy: { createdAt: "desc" },
    take: Math.min(Number(limit), 100),
    skip: Number(offset),
  });

  return res.json(notifications);
});