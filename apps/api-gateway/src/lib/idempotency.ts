import { redis } from "./redis";

const TTL = 86400;

export async function checkIdempotency(key: string): Promise<boolean> {
  const exists = await redis.exists(`idem:${key}`);
  return exists === 1;
}

export async function markIdempotency(key: string): Promise<void> {
  await redis.set(`idem:${key}`, "1", "EX", TTL);
}