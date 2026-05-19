import { NotificationBell } from '../components/NotificationBell'

export default function Home() {
  return (
    <main className="min-h-screen p-8">
      <div className="max-w-4xl mx-auto">
        <h1 className="text-2xl font-bold mb-4">NotifyFlow Dashboard</h1>
        <div className="flex items-center gap-4">
          <p className="text-gray-600">Welcome to the notification system</p>
          <NotificationBell userId="demo-user" />
        </div>
        <div className="mt-8">
          <a href="/history" className="text-blue-600 hover:underline">
            View Notification History →
          </a>
        </div>
      </div>
    </main>
  )
}