import { type ReactNode } from 'react'
import { Sidebar } from './sidebar'
import { Header }  from './header'

export function AppShell({ children }: { children: ReactNode }) {
  return (
    <div className="min-h-screen bg-graphite-950">
      <Sidebar />
      <Header />
      <main className="ml-14 mt-14 min-h-[calc(100vh-3.5rem)] p-6">
        {children}
      </main>
    </div>
  )
}
