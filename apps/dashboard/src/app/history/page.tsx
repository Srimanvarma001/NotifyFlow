export const dynamic = 'force-dynamic';

const STATUS_COLORS: Record<string, string> = {
  delivered: "bg-green-100 text-green-700",
  pending:   "bg-yellow-100 text-yellow-700",
  failed:    "bg-red-100 text-red-700",
};

interface Notification {
  id: string;
  title: string;
  body: string;
  channel: string;
  status: string;
  createdAt: string;
}

async function getNotifications(): Promise<Notification[]> {
  // In production: get userId from session
  // For now, return mock data or fetch from API
  return [];
}

export default async function HistoryPage() {
  const notifications = await getNotifications();

  return (
    <div className="max-w-3xl mx-auto py-8 px-4">
      <h1 className="text-xl font-semibold mb-6">Notification History</h1>
      <div className="space-y-3">
        {notifications.length === 0 ? (
          <p className="text-gray-500">No notifications yet.</p>
        ) : (
          notifications.map(n => (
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
          ))
        )}
      </div>
    </div>
  );
}