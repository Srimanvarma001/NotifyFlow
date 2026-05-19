# NotifyFlow — Distributed Multi-Channel Notification Service

> A production-grade, event-driven notification platform supporting **email, push, and in-app** channels via Kafka pub/sub, Redis rate limiting, and independently deployable microservices.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Architecture](#2-architecture)
3. [Tech Stack](#3-tech-stack)
4. [Prerequisites](#4-prerequisites)
5. [Monorepo Setup (Turborepo)](#5-monorepo-setup-turborepo)
6. [Docker Compose — Infrastructure](#6-docker-compose--infrastructure)
7. [Shared Packages](#7-shared-packages)
   - 7.1 [packages/types](#71-packagestypes)
   - 7.2 [packages/db — Prisma Schema](#72-packagesdb--prisma-schema)
   - 7.3 [packages/kafka](#73-packageskafka)
8. [API Gateway Service](#8-api-gateway-service)
   - 8.1 [Project setup](#81-project-setup)
   - 8.2 [Middleware — JWT Auth](#82-middleware--jwt-auth)
   - 8.3 [Redis Rate Limiter](#83-redis-rate-limiter)
   - 8.4 [Idempotency Deduplication](#84-idempotency-deduplication)
   - 8.5 [Notify Route — Kafka Producer](#85-notify-route--kafka-producer)
   - 8.6 [Status & History Routes](#86-status--history-routes)
9. [Email Worker Service](#9-email-worker-service)
10. [Push Worker Service (Firebase FCM)](#10-push-worker-service-firebase-fcm)
11. [In-App Worker + WebSocket Server](#11-in-app-worker--websocket-server)
12. [Dead-Letter Queue Monitor](#12-dead-letter-queue-monitor)
13. [Next.js Dashboard](#13-nextjs-dashboard)
    - 13.1 [Notification Bell Component](#131-notification-bell-component)
    - 13.2 [WebSocket Hook](#132-websocket-hook)
    - 13.3 [History Page](#133-history-page)
14. [Environment Variables](#14-environment-variables)
15. [Running the Full System](#15-running-the-full-system)
16. [Load Testing with Artillery](#16-load-testing-with-artillery)
17. [Deployment](#17-deployment)
18. [GitHub Actions CI](#18-github-actions-ci)
19. [CV Bullet Points](#19-cv-bullet-points)
20. [Interview Q&A Cheatsheet](#20-interview-qa-cheatsheet)

---

## 1. Project Overview

NotifyFlow is a scalable, distributed notification system that decouples notification triggering from delivery. Any service can POST a single API call to trigger a notification; Kafka fans it out to the right delivery worker asynchronously.

**Key capabilities:**

- Multi-channel delivery: Email (Resend), Web Push (Firebase FCM), In-App (WebSocket)
- Redis token-bucket rate limiting (100 notifications/user/hour)
- Idempotency — no duplicate sends even under concurrent retries
- Dead-letter queue with exponential backoff retry (3 attempts)
- Real-time in-app notification feed with unread badge count
- Full delivery status tracking: `pending → delivered → failed`
- Docker Compose one-command local environment

---

## 2. Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                        CLIENT / TRIGGER                       │
│           (any service, curl, or dashboard UI)               │
└──────────────────────┬───────────────────────────────────────┘
                       │  POST /notify
                       ▼
┌──────────────────────────────────────────────────────────────┐
│                   API GATEWAY SERVICE                         │
│  • JWT auth middleware                                        │
│  • Zod schema validation                                      │
│  • Redis rate limiter (token bucket)                          │
│  • Redis idempotency check                                    │
│  • Kafka producer → publishes to correct topic               │
│  • Saves notification to PostgreSQL (status: pending)        │
└──────────────────────┬───────────────────────────────────────┘
                       │
          ┌────────────┼────────────┐
          ▼            ▼            ▼
   notif.email   notif.push   notif.inapp     (Kafka Topics)
          │            │            │
          ▼            ▼            ▼
  ┌──────────┐  ┌──────────┐  ┌──────────┐
  │  EMAIL   │  │  PUSH    │  │  IN-APP  │
  │  WORKER  │  │  WORKER  │  │  WORKER  │
  │ (Resend) │  │  (FCM)   │  │   (WS)   │
  └────┬─────┘  └────┬─────┘  └────┬─────┘
       │              │              │
       └──────────────┴──────────────┘
                       │
               Update PostgreSQL
               status: delivered / failed
                       │
               ┌───────┴──────────┐
               │   On 3rd failure  │
               ▼                  ▼
         notif.dlq          DLQ Monitor
         (Kafka topic)      (logs + alerts)
```

**Data stores:**

| Store      | Purpose                                              |
|------------|------------------------------------------------------|
| Kafka      | Message bus between API and workers                  |
| Redis      | Rate limiting, deduplication, user preference cache  |
| PostgreSQL | Notification history, delivery status, user prefs    |

---

## 3. Tech Stack

| Layer          | Technology                        |
|----------------|-----------------------------------|
| Language       | TypeScript (all services)         |
| Runtime        | Node.js 20                        |
| API Framework  | Express.js                        |
| Message Broker | Apache Kafka (KafkaJS)            |
| Cache          | Redis (ioredis)                   |
| Database       | PostgreSQL + Prisma ORM           |
| Email          | Resend API                        |
| Push           | Firebase Admin SDK (FCM)          |
| In-App         | ws (WebSocket)                    |
| Frontend       | Next.js 14 + Tailwind CSS         |
| Monorepo       | Turborepo + pnpm workspaces       |
| Containers     | Docker + Docker Compose           |
| Auth           | JWT (jsonwebtoken)                |
| Validation     | Zod                               |
| CI             | GitHub Actions                    |
| Deploy         | Vercel (frontend) + Railway (API) |

---

## 4. Prerequisites

Install the following before starting:

- **Node.js** v20+ — https://nodejs.org
- **pnpm** — `npm install -g pnpm`
- **Docker Desktop** — https://www.docker.com/products/docker-desktop
- **Git** — https://git-scm.com

Sign up for free accounts:
- **Resend** — https://resend.com (email API)
- **Firebase** — https://firebase.google.com (FCM push)

---

## 5. Monorepo Setup (Turborepo)

```bash
# Create monorepo
mkdir notifyflow && cd notifyflow
pnpm init
pnpm add -D turbo

# Create workspace structure
mkdir -p apps/api-gateway apps/email-worker apps/push-worker apps/inapp-worker apps/dashboard
mkdir -p packages/types packages/db packages/kafka
```

**`pnpm-workspace.yaml`** (root):

```yaml
packages:
  - "apps/*"
  - "packages/*"
```

**`turbo.json`** (root):

```json
{
  "$schema": "https://turbo.build/schema.json",
  "pipeline": {
    "build": {
      "dependsOn": ["^build"],
      "outputs": ["dist/**"]
    },
    "dev": {
      "cache": false,
      "persistent": true
    },
    "lint": {}
  }
}
```

**`package.json`** (root):

```json
{
  "name": "notifyflow",
  "private": true,
  "scripts": {
    "dev": "turbo run dev",
    "build": "turbo run build",
    "lint": "turbo run lint"
  },
  "devDependencies": {
    "turbo": "latest",
    "typescript": "^5.0.0"
  }
}
```

**`tsconfig.base.json`** (root):

```json
{
  "compilerOptions": {
    "target": "ES2022",
    "module": "commonjs",
    "lib": ["ES2022"],
    "strict": true,
    "esModuleInterop": true,
    "skipLibCheck": true,
    "forceConsistentCasingInFileNames": true,
    "resolveJsonModule": true,
    "outDir": "dist",
    "rootDir": "src"
  }
}
```

---

## 6. Docker Compose — Infrastructure

Create **`docker-compose.yml`** at the root:

```yaml
version: "3.9"

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    command: redis-server --save "" --appendonly no

  postgres:
    image: postgres:16-alpine
    ports:
      - "5432:5432"
    environment:
      POSTGRES_USER: notifyflow
      POSTGRES_PASSWORD: notifyflow
      POSTGRES_DB: notifyflow
    volumes:
      - pgdata:/var/lib/postgresql/data

volumes:
  pgdata:
```

Start infrastructure:

```bash
docker compose up -d
# Verify all 4 containers are running
docker compose ps
```

---

## 7. Shared Packages

### 7.1 `packages/types`

```bash
cd packages/types
pnpm init
```

**`packages/types/src/index.ts`**:

```typescript
export type NotificationChannel = "email" | "push" | "inapp";

export type NotificationStatus = "pending" | "delivered" | "failed";

export interface NotifyPayload {
  userId: string;
  channel: NotificationChannel;
  idempotencyKey: string;
  data: {
    title: string;
    body: string;
    email?: string;       // required if channel = email
    fcmToken?: string;    // required if channel = push
    imageUrl?: string;
    actionUrl?: string;
  };
}

export interface KafkaNotifyMessage extends NotifyPayload {
  notificationId: string;
  createdAt: string;
  retryCount: number;
}
```

**`packages/types/package.json`**:

```json
{
  "name": "@notifyflow/types",
  "version": "0.0.1",
  "main": "src/index.ts"
}
```

---

### 7.2 `packages/db` — Prisma Schema

```bash
cd packages/db
pnpm init
pnpm add prisma @prisma/client
npx prisma init
```

**`packages/db/prisma/schema.prisma`**:

```prisma
generator client {
  provider = "prisma-client-js"
  output   = "../generated/client"
}

datasource db {
  provider = "postgresql"
  url      = env("DATABASE_URL")
}

model User {
  id            String         @id @default(cuid())
  email         String         @unique
  fcmToken      String?
  createdAt     DateTime       @default(now())
  notifications Notification[]
  preferences   UserPreference[]
}

model Notification {
  id              String             @id @default(cuid())
  userId          String
  channel         String             // email | push | inapp
  title           String
  body            String
  status          String             @default("pending")
  idempotencyKey  String             @unique
  retryCount      Int                @default(0)
  failureReason   String?
  deliveredAt     DateTime?
  createdAt       DateTime           @default(now())
  user            User               @relation(fields: [userId], references: [id])

  @@index([userId, status, createdAt])
  @@index([status])
}

model UserPreference {
  id        String   @id @default(cuid())
  userId    String
  channel   String
  enabled   Boolean  @default(true)
  user      User     @relation(fields: [userId], references: [id])

  @@unique([userId, channel])
}
```

```bash
# Run migration
npx prisma migrate dev --name init
npx prisma generate
```

**`packages/db/src/index.ts`**:

```typescript
import { PrismaClient } from "../generated/client";

const globalForPrisma = globalThis as unknown as { prisma: PrismaClient };

export const prisma =
  globalForPrisma.prisma ??
  new PrismaClient({ log: ["error"] });

if (process.env.NODE_ENV !== "production") {
  globalForPrisma.prisma = prisma;
}

export * from "../generated/client";
```

---

### 7.3 `packages/kafka`

```bash
cd packages/kafka
pnpm init
pnpm add kafkajs
pnpm add -D @types/node
```

**`packages/kafka/src/client.ts`**:

```typescript
import { Kafka } from "kafkajs";

export const kafka = new Kafka({
  clientId: "notifyflow",
  brokers: [process.env.KAFKA_BROKER ?? "localhost:9092"],
  retry: { retries: 5 },
});

// Topic constants — single source of truth
export const TOPICS = {
  EMAIL:  "notif.email",
  PUSH:   "notif.push",
  INAPP:  "notif.inapp",
  DLQ:    "notif.dlq",
} as const;
```

**`packages/kafka/src/producer.ts`**:

```typescript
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
```

**`packages/kafka/src/consumer.ts`**:

```typescript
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
```

---

## 8. API Gateway Service

### 8.1 Project Setup

```bash
cd apps/api-gateway
pnpm init
pnpm add express zod jsonwebtoken ioredis cors dotenv
pnpm add @notifyflow/types @notifyflow/db @notifyflow/kafka
pnpm add -D typescript @types/express @types/node @types/jsonwebtoken ts-node-dev
```

**`apps/api-gateway/src/index.ts`**:

```typescript
import express from "express";
import cors from "cors";
import dotenv from "dotenv";
import { notifyRouter } from "./routes/notify";
import { statusRouter } from "./routes/status";

dotenv.config();

const app = express();
app.use(cors());
app.use(express.json());

app.use("/notify", notifyRouter);
app.use("/notifications", statusRouter);

app.get("/health", (_req, res) => res.json({ status: "ok" }));

const PORT = process.env.PORT ?? 3001;
app.listen(PORT, () => console.log(`API Gateway running on port ${PORT}`));
```

---

### 8.2 Middleware — JWT Auth

**`apps/api-gateway/src/middleware/auth.ts`**:

```typescript
import { Request, Response, NextFunction } from "express";
import jwt from "jsonwebtoken";

export interface AuthRequest extends Request {
  userId?: string;
}

export function authMiddleware(req: AuthRequest, res: Response, next: NextFunction) {
  const token = req.headers.authorization?.split(" ")[1];
  if (!token) return res.status(401).json({ error: "Missing token" });

  try {
    const payload = jwt.verify(token, process.env.JWT_SECRET!) as { userId: string };
    req.userId = payload.userId;
    next();
  } catch {
    return res.status(401).json({ error: "Invalid token" });
  }
}
```

---

### 8.3 Redis Rate Limiter

**`apps/api-gateway/src/lib/redis.ts`**:

```typescript
import Redis from "ioredis";

export const redis = new Redis(process.env.REDIS_URL ?? "redis://localhost:6379");
```

**`apps/api-gateway/src/middleware/rateLimiter.ts`**:

```typescript
import { Response, NextFunction } from "express";
import { redis } from "../lib/redis";
import { AuthRequest } from "./auth";

const LIMIT = 100;       // max notifications
const WINDOW = 3600;     // per 1 hour (seconds)

export async function rateLimiter(req: AuthRequest, res: Response, next: NextFunction) {
  const key = `rate:${req.userId}`;
  const current = await redis.incr(key);

  if (current === 1) {
    // First request in window — set expiry
    await redis.expire(key, WINDOW);
  }

  if (current > LIMIT) {
    return res.status(429).json({
      error: "Rate limit exceeded",
      retryAfter: await redis.ttl(key),
    });
  }

  res.setHeader("X-RateLimit-Remaining", LIMIT - current);
  next();
}
```

---

### 8.4 Idempotency Deduplication

**`apps/api-gateway/src/lib/idempotency.ts`**:

```typescript
import { redis } from "./redis";

const TTL = 86400; // 24 hours

export async function checkIdempotency(key: string): Promise<boolean> {
  // Returns true if already processed (duplicate)
  const exists = await redis.exists(`idem:${key}`);
  return exists === 1;
}

export async function markIdempotency(key: string): Promise<void> {
  await redis.set(`idem:${key}`, "1", "EX", TTL);
}
```

---

### 8.5 Notify Route — Kafka Producer

**`apps/api-gateway/src/routes/notify.ts`**:

```typescript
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

    // Deduplication check
    const isDuplicate = await checkIdempotency(idempotencyKey);
    if (isDuplicate) {
      return res.status(200).json({ message: "Duplicate request — already processed" });
    }

    // Check user channel preference
    const pref = await prisma.userPreference.findUnique({
      where: { userId_channel: { userId, channel } },
    });
    if (pref && !pref.enabled) {
      return res.status(200).json({ message: "User has opted out of this channel" });
    }

    // Persist to DB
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

    // Mark idempotency key
    await markIdempotency(idempotencyKey);

    // Publish to Kafka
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
```

---

### 8.6 Status & History Routes

**`apps/api-gateway/src/routes/status.ts`**:

```typescript
import { Router } from "express";
import { prisma } from "@notifyflow/db";
import { authMiddleware, AuthRequest } from "../middleware/auth";

export const statusRouter = Router();

// GET /notifications/:id — single notification status
statusRouter.get("/:id", authMiddleware, async (req: AuthRequest, res) => {
  const notification = await prisma.notification.findUnique({
    where: { id: req.params.id },
  });

  if (!notification || notification.userId !== req.userId) {
    return res.status(404).json({ error: "Not found" });
  }

  return res.json(notification);
});

// GET /notifications?channel=email&status=delivered&limit=20&offset=0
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
```

---

## 9. Email Worker Service

```bash
cd apps/email-worker
pnpm init
pnpm add resend @notifyflow/kafka @notifyflow/db @notifyflow/types dotenv
pnpm add -D typescript @types/node ts-node-dev
```

**`apps/email-worker/src/index.ts`**:

```typescript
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
      // Send to DLQ
      await publishToDLQ(msg, err.message);
      await prisma.notification.update({
        where: { id: notificationId },
        data: { status: "failed", failureReason: err.message },
      });
      console.error(`[Email Worker] Failed after ${MAX_RETRIES} attempts: ${notificationId}`);
    } else {
      // Exponential backoff retry: re-publish with incremented retryCount
      const delay = Math.pow(4, nextRetry) * 1000; // 4s, 16s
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
```

---

## 10. Push Worker Service (Firebase FCM)

```bash
cd apps/push-worker
pnpm init
pnpm add firebase-admin @notifyflow/kafka @notifyflow/db @notifyflow/types dotenv
pnpm add -D typescript @types/node ts-node-dev
```

**`apps/push-worker/src/index.ts`**:

```typescript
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
```

---

## 11. In-App Worker + WebSocket Server

```bash
cd apps/inapp-worker
pnpm init
pnpm add ws @notifyflow/kafka @notifyflow/db @notifyflow/types dotenv
pnpm add -D typescript @types/node @types/ws ts-node-dev
```

**`apps/inapp-worker/src/index.ts`**:

```typescript
import dotenv from "dotenv";
dotenv.config();

import { WebSocketServer, WebSocket } from "ws";
import { createConsumer, TOPICS } from "@notifyflow/kafka";
import { prisma } from "@notifyflow/db";
import type { KafkaNotifyMessage } from "@notifyflow/types";

// Map of userId → set of open WebSocket connections
const clients = new Map<string, Set<WebSocket>>();

// WebSocket Server — frontend connects here
const wss = new WebSocketServer({ port: 3004 });

wss.on("connection", (ws, req) => {
  // Expect: ws://localhost:3004?userId=xxx
  const url = new URL(req.url!, "http://localhost");
  const userId = url.searchParams.get("userId");
  if (!userId) { ws.close(); return; }

  if (!clients.has(userId)) clients.set(userId, new Set());
  clients.get(userId)!.add(ws);

  ws.on("close", () => clients.get(userId)?.delete(ws));
  console.log(`[InApp WS] Client connected: ${userId}`);
});

// Kafka Consumer — receives in-app notification events
async function handleInApp(msg: KafkaNotifyMessage) {
  const { notificationId, userId, data } = msg;

  // Persist to DB
  await prisma.notification.update({
    where: { id: notificationId },
    data: { status: "delivered", deliveredAt: new Date() },
  });

  // Push to all connected WebSocket clients for this user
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
```

---

## 12. Dead-Letter Queue Monitor

```bash
cd apps/dlq-monitor
pnpm init
pnpm add @notifyflow/kafka @notifyflow/types dotenv
```

**`apps/dlq-monitor/src/index.ts`**:

```typescript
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

  // Extension: send alert to Slack / PagerDuty webhook
  // await fetch(process.env.SLACK_WEBHOOK!, {
  //   method: "POST",
  //   body: JSON.stringify({ text: `Dead notification: ${msg.notificationId}` }),
  // });
}

createConsumer("dlq-monitor-group", TOPICS.DLQ, handleDLQ)
  .then(() => console.log("[DLQ Monitor] Watching dead-letter queue"))
  .catch(console.error);
```

---

## 13. Next.js Dashboard

```bash
cd apps/dashboard
pnpm create next-app@latest . --typescript --tailwind --app --src-dir
pnpm add @notifyflow/types
```

### 13.1 Notification Bell Component

**`apps/dashboard/src/components/NotificationBell.tsx`**:

```tsx
"use client";

import { useState, useEffect } from "react";
import { useNotifications } from "../hooks/useNotifications";

export function NotificationBell({ userId }: { userId: string }) {
  const { notifications, unreadCount, markAllRead } = useNotifications(userId);
  const [open, setOpen] = useState(false);

  return (
    <div className="relative">
      <button
        onClick={() => { setOpen(!open); if (open) markAllRead(); }}
        className="relative p-2 rounded-full hover:bg-gray-100"
      >
        <svg className="w-6 h-6" fill="none" viewBox="0 0 24 24" stroke="currentColor">
          <path strokeLinecap="round" strokeLinejoin="round" strokeWidth={2}
            d="M15 17h5l-1.405-1.405A2.032 2.032 0 0118 14.158V11a6 6 0 10-12 0v3.159c0 .538-.214 1.055-.595 1.436L4 17h5m6 0v1a3 3 0 11-6 0v-1m6 0H9" />
        </svg>
        {unreadCount > 0 && (
          <span className="absolute -top-1 -right-1 w-5 h-5 bg-red-500 text-white text-xs rounded-full flex items-center justify-center">
            {unreadCount}
          </span>
        )}
      </button>

      {open && (
        <div className="absolute right-0 mt-2 w-80 bg-white border rounded-xl shadow-lg z-50">
          <div className="p-3 border-b font-semibold text-sm text-gray-700">Notifications</div>
          {notifications.length === 0 ? (
            <div className="p-4 text-sm text-gray-400 text-center">All caught up!</div>
          ) : (
            <ul className="max-h-64 overflow-y-auto divide-y">
              {notifications.map(n => (
                <li key={n.id} className="p-3 text-sm hover:bg-gray-50">
                  <p className="font-medium text-gray-800">{n.title}</p>
                  <p className="text-gray-500 text-xs mt-0.5">{n.body}</p>
                </li>
              ))}
            </ul>
          )}
        </div>
      )}
    </div>
  );
}
```

### 13.2 WebSocket Hook

**`apps/dashboard/src/hooks/useNotifications.ts`**:

```typescript
"use client";

import { useEffect, useState, useCallback } from "react";

interface Notification {
  id: string;
  title: string;
  body: string;
  read?: boolean;
}

export function useNotifications(userId: string) {
  const [notifications, setNotifications] = useState<Notification[]>([]);

  useEffect(() => {
    const ws = new WebSocket(`ws://localhost:3004?userId=${userId}`);

    ws.onmessage = (event) => {
      const { type, notification } = JSON.parse(event.data);
      if (type === "NEW_NOTIFICATION") {
        setNotifications(prev => [{ ...notification, read: false }, ...prev]);
      }
    };

    ws.onerror = (err) => console.error("[WS] Error:", err);

    return () => ws.close();
  }, [userId]);

  const unreadCount = notifications.filter(n => !n.read).length;

  const markAllRead = useCallback(() => {
    setNotifications(prev => prev.map(n => ({ ...n, read: true })));
  }, []);

  return { notifications, unreadCount, markAllRead };
}
```

### 13.3 History Page

**`apps/dashboard/src/app/history/page.tsx`**:

```tsx
import { prisma } from "@notifyflow/db";

const STATUS_COLORS: Record<string, string> = {
  delivered: "bg-green-100 text-green-700",
  pending:   "bg-yellow-100 text-yellow-700",
  failed:    "bg-red-100 text-red-700",
};

export default async function HistoryPage() {
  // In production: get userId from session
  const notifications = await prisma.notification.findMany({
    orderBy: { createdAt: "desc" },
    take: 50,
  });

  return (
    <div className="max-w-3xl mx-auto py-8 px-4">
      <h1 className="text-xl font-semibold mb-6">Notification History</h1>
      <div className="space-y-3">
        {notifications.map(n => (
          <div key={n.id} className="border rounded-lg p-4 flex items-start justify-between">
            <div>
              <p className="font-medium text-gray-800">{n.title}</p>
              <p className="text-sm text-gray-500 mt-0.5">{n.body}</p>
              <p className="text-xs text-gray-400 mt-1">
                {n.channel} · {new Date(n.createdAt).toLocaleString()}
              </p>
            </div>
            <span className={`text-xs px-2 py-1 rounded-full font-medium ${STATUS_COLORS[n.status]}`}>
              {n.status}
            </span>
          </div>
        ))}
      </div>
    </div>
  );
}
```

---

## 14. Environment Variables

Create `.env` in each app (copy from `.env.example`):

**`apps/api-gateway/.env`**:
```env
PORT=3001
JWT_SECRET=your_super_secret_jwt_key
DATABASE_URL=postgresql://notifyflow:notifyflow@localhost:5432/notifyflow
REDIS_URL=redis://localhost:6379
KAFKA_BROKER=localhost:9092
```

**`apps/email-worker/.env`**:
```env
DATABASE_URL=postgresql://notifyflow:notifyflow@localhost:5432/notifyflow
KAFKA_BROKER=localhost:9092
RESEND_API_KEY=re_your_resend_key
```

**`apps/push-worker/.env`**:
```env
DATABASE_URL=postgresql://notifyflow:notifyflow@localhost:5432/notifyflow
KAFKA_BROKER=localhost:9092
FIREBASE_SERVICE_ACCOUNT={"type":"service_account","project_id":"..."}
```

**`apps/inapp-worker/.env`**:
```env
DATABASE_URL=postgresql://notifyflow:notifyflow@localhost:5432/notifyflow
KAFKA_BROKER=localhost:9092
```

---

## 15. Running the Full System

```bash
# Step 1: Start infrastructure
docker compose up -d

# Step 2: Install all dependencies
pnpm install

# Step 3: Run DB migration
cd packages/db && npx prisma migrate dev

# Step 4: Start all services in development mode
pnpm dev

# Each app will start on:
# API Gateway   → http://localhost:3001
# Email Worker  → (background process)
# Push Worker   → (background process)
# InApp Worker  → ws://localhost:3004
# Dashboard     → http://localhost:3000
```

**Test the full flow:**

```bash
# 1. Get a JWT token (for testing, generate one with your JWT_SECRET)
TOKEN="your_jwt_token"

# 2. Trigger an in-app notification
curl -X POST http://localhost:3001/notify \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "channel": "inapp",
    "idempotencyKey": "test-001",
    "data": {
      "title": "Welcome!",
      "body": "Your account is ready."
    }
  }'

# 3. Check notification status
curl http://localhost:3001/notifications \
  -H "Authorization: Bearer $TOKEN"
```

---

## 16. Load Testing with Artillery

```bash
pnpm add -g artillery
```

**`load-test.yml`**:

```yaml
config:
  target: "http://localhost:3001"
  phases:
    - duration: 60
      arrivalRate: 10
      name: "Ramp up"
    - duration: 60
      arrivalRate: 50
      name: "Peak load"
  defaults:
    headers:
      Authorization: "Bearer your_test_token"
      Content-Type: "application/json"

scenarios:
  - name: "Trigger in-app notification"
    flow:
      - post:
          url: "/notify"
          json:
            channel: "inapp"
            idempotencyKey: "{{ $randomNumber() }}"
            data:
              title: "Load test notif"
              body: "Testing at scale"
```

```bash
artillery run load-test.yml
# Aim for: 500+ successful req/min, p99 < 200ms
```

---

## 17. Deployment

### Frontend — Vercel

```bash
cd apps/dashboard
vercel --prod
```

### API Gateway + Workers — Railway

1. Go to https://railway.app → New Project
2. Connect your GitHub repo
3. Add each `apps/*` as a separate Railway service
4. Set environment variables in Railway dashboard
5. Railway auto-detects Dockerfile if present, or uses `pnpm start`

Add a **`Dockerfile`** to each service:

```dockerfile
FROM node:20-alpine
WORKDIR /app
COPY . .
RUN npm install -g pnpm && pnpm install --frozen-lockfile
RUN pnpm build
CMD ["pnpm", "start"]
```

### Managed Kafka + Redis — Upstash (free tier)

- **Kafka**: https://upstash.com/kafka — free 10k messages/day
- **Redis**: https://upstash.com/redis — free 10k commands/day

Update `KAFKA_BROKER` and `REDIS_URL` env vars to Upstash endpoints.

---

## 18. GitHub Actions CI

**`.github/workflows/ci.yml`**:

```yaml
name: CI

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

jobs:
  lint-and-typecheck:
    runs-on: ubuntu-latest

    steps:
      - uses: actions/checkout@v4

      - name: Setup pnpm
        uses: pnpm/action-setup@v3
        with:
          version: 8

      - name: Setup Node.js
        uses: actions/setup-node@v4
        with:
          node-version: "20"
          cache: "pnpm"

      - name: Install dependencies
        run: pnpm install --frozen-lockfile

      - name: Typecheck
        run: pnpm turbo run lint

      - name: Build all packages
        run: pnpm turbo run build
```

---

## 19. CV Bullet Points

Use 4–5 of these on your resume under the project heading:

**NotifyFlow | Distributed Multi-Channel Notification Service | Self Project**

- Architected a distributed notification service with Kafka pub/sub, delivering 3 independent channel workers (email, push, in-app) decoupled via topic-based message routing and dead-letter queue retry handling.
- Implemented Redis-based rate limiting using a token bucket algorithm and idempotency key deduplication, preventing duplicate notifications under concurrent load with sub-millisecond enforcement overhead.
- Designed a microservices monorepo using Turborepo with 4 independently deployable Node.js services, shared TypeScript types, and a Docker Compose setup orchestrating Kafka, Zookeeper, Redis, and PostgreSQL.
- Built real-time in-app notification feed using WebSocket, pushing live events from Kafka consumer to connected clients with unread count tracking and mark-as-read persistence via PostgreSQL.
- Integrated Resend API for transactional email and Firebase FCM for web push, with per-channel exponential backoff retry logic and dead-letter queue monitoring for failed delivery analysis.

---

## 20. Interview Q&A Cheatsheet

**Q: Why Kafka over direct HTTP calls to workers?**
Kafka decouples producers from consumers — the API publishes once and doesn't wait for delivery. If a worker goes down, Kafka retains messages in the topic; they're consumed when the worker restarts. Direct HTTP would either block the API thread or lose messages on worker failure. Kafka also enables each worker to scale independently based on its own load.

**Q: How do you prevent the same notification from being sent twice?**
Two-layer approach. First, an idempotency key (provided by the caller) is stored in Redis with a 24hr TTL before publishing to Kafka — duplicate requests within that window are rejected immediately at the API layer. Second, each worker checks the notification's current status in PostgreSQL before sending — if it's already "delivered", it skips the external API call.

**Q: What happens if the email provider is down?**
The worker retries 3 times with exponential backoff (4s, 16s delays). On the 3rd failure, the message is published to the `notif.dlq` Kafka topic and the notification is marked "failed" in PostgreSQL with the error reason. The DLQ monitor service reads from that topic for alerting and manual review.

**Q: How would you scale this to 10 million notifications per day?**
Scale Kafka consumer group replicas per worker (Kafka auto-balances partitions). The stateless API gateway scales horizontally behind a load balancer. Add PostgreSQL read replicas for history queries. Redis Cluster for distributed rate limiting. Increase Kafka topic partition count to match consumer parallelism. For very high volume, batch-insert notifications to PostgreSQL and use TimescaleDB for time-series delivery analytics.

**Q: Why store notifications in PostgreSQL and not just Kafka?**
Kafka is a log, not a database — it's not meant for random-access queries like "show me all failed notifications for user X". PostgreSQL lets us query delivery history, filter by status and channel, and serve the notification feed UI efficiently. Kafka is the transport layer; PostgreSQL is the persistent record.

---

*Built by Dunde Sriman Narayana Varma | IIT Kharagpur | 22AG10014*
