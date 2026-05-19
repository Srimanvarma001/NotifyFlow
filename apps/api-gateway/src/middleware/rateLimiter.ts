import { Response, NextFunction } from "express";
import { redis } from "../lib/redis";
import { AuthRequest } from "./auth";

const LIMIT = 100;
const WINDOW = 3600;

export async function rateLimiter(req: AuthRequest, res: Response, next: NextFunction) {
  const key = `rate:${req.userId}`;
  const current = await redis.incr(key);

  if (current === 1) {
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