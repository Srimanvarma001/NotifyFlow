import './globals.css'
import type { Metadata } from 'next'

export const metadata: Metadata = {
  title: 'NotifyFlow Dashboard',
  description: 'Distributed Notification Service Dashboard',
}

export default function RootLayout({
  children,
}: {
  children: React.ReactNode
}) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  )
}