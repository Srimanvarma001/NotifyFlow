export type NotificationChannel = "email" | "push" | "inapp";

export type NotificationStatus = "pending" | "delivered" | "failed";

export interface NotifyPayload {
  userId: string;
  channel: NotificationChannel;
  idempotencyKey: string;
  data: {
    title: string;
    body: string;
    email?: string;
    fcmToken?: string;
    imageUrl?: string;
    actionUrl?: string;
  };
}

export interface KafkaNotifyMessage extends NotifyPayload {
  notificationId: string;
  createdAt: string;
  retryCount: number;
}