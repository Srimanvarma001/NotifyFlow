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