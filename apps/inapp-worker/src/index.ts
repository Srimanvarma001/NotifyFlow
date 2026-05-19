import dotenv from "dotenv";
dotenv.config();

import { WebSocketServer, WebSocket } from "ws";
import { createConsumer, TOPICS } from "@notifyflow/kafka";
import { prisma } from "@notifyflow/db";
import type { KafkaNotifyMessage } from "@notifyflow/types";

const clients = new Map<string, Set<WebSocket>>();

const wss = new WebSocketServer({ port: 3004 });

wss.on("connection", (ws, req) => {
  const url = new URL(req.url!, "http://localhost");
  const userId = url.searchParams.get("userId");
  if (!userId) { ws.close(); return; }

  if (!clients.has(userId)) clients.set(userId, new Set());
  clients.get(userId)!.add(ws);

  ws.on("close", () => clients.get(userId)?.delete(ws));
  console.log(`[InApp WS] Client connected: ${userId}`);
});

async function handleInApp(msg: KafkaNotifyMessage) {
  const { notificationId, userId, data } = msg;

  await prisma.notification.update({
    where: { id: notificationId },
    data: { status: "delivered", deliveredAt: new Date() },
  });

  const userClients = clients.get(userId);
  if (userClients) {
    const payload = JSON.stringify({
      type: "NEW_NOTIFICATION",
      notification: { id: notificationId, title: data.title, body: data.body },
    });
    userClients.forEach(ws => {
      if (ws.readyState === WebSocket.OPEN) ws.send(payload);
    });
  }
}

createConsumer("inapp-worker-group", TOPICS.INAPP, handleInApp)
  .then(() => console.log("[InApp Worker] Started on ws://localhost:3004"))
  .catch(console.error);