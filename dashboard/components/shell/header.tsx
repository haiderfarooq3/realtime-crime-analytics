'use client'

import { useEffect, useState } from 'react'
import { clsx } from 'clsx'

interface ConnectionStatus {
  postgres: boolean
  mongo:    boolean
}

function ConnectionDot({ ok }: { ok: boolean | null }) {
  return (
    <span className="relative inline-flex items-center gap-1.5">
      <span
        className={clsx(
          'w-1.5 h-1.5 rounded-full',
          ok === null ? 'bg-graphite-500' :
          ok          ? 'bg-teal-400'    :
                        'bg-oxblood-400',
          ok && 'animate-pulse-dot',
        )}
      />
    </span>
  )
}

export function Header() {
  const [status, setStatus]   = useState<ConnectionStatus | null>(null)
  const [now, setNow]         = useState('')

  // Refresh connection status every 30s
  useEffect(() => {
    async function checkHealth() {
      try {
        const res  = await fetch('/api/health')
        const data = await res.json() as ConnectionStatus
        setStatus(data)
      } catch {
        setStatus({ postgres: false, mongo: false })
      }
    }
    checkHealth()
    const id = setInterval(checkHealth, 30_000)
    return () => clearInterval(id)
  }, [])

  // Clock update every 10s
  useEffect(() => {
    function tick() {
      setNow(new Date().toLocaleTimeString('en-US', {
        hour:   '2-digit',
        minute: '2-digit',
        second: '2-digit',
        hour12: false,
      }))
    }
    tick()
    const id = setInterval(tick, 10_000)
    return () => clearInterval(id)
  }, [])

  const pgOk    = status?.postgres ?? null
  const mongoOk = status?.mongo    ?? null

  return (
    <header className="fixed top-0 left-14 right-0 z-30 h-14 flex items-center justify-between px-6 border-b border-graphite-700 bg-graphite-900/90 backdrop-blur-sm">
      {/* Left: breadcrumb + context */}
      <div className="flex items-center gap-3">
        <span className="flex items-center gap-1.5 text-xs font-mono text-graphite-400">
          <span className="w-1.5 h-1.5 rounded-full bg-oxblood-400 animate-pulse-dot" />
          <span className="text-graphite-200">Live</span>
          <span className="text-graphite-600">·</span>
          <span>Chicago</span>
          <span className="text-graphite-600">·</span>
          <span>2001–Present</span>
        </span>
      </div>

      {/* Right: connection status + clock */}
      <div className="flex items-center gap-4">
        <div className="flex items-center gap-3 text-2xs font-mono text-graphite-500">
          <span className="flex items-center gap-1.5">
            <ConnectionDot ok={pgOk} />
            <span className={pgOk === true ? 'text-graphite-400' : pgOk === false ? 'text-oxblood-400' : 'text-graphite-600'}>
              PG
            </span>
          </span>
          <span className="text-graphite-700">|</span>
          <span className="flex items-center gap-1.5">
            <ConnectionDot ok={mongoOk} />
            <span className={mongoOk === true ? 'text-graphite-400' : mongoOk === false ? 'text-oxblood-400' : 'text-graphite-600'}>
              MDB
            </span>
          </span>
        </div>

        {now && (
          <span className="font-mono text-xs text-graphite-500 w-20 text-right tnum">
            {now}
          </span>
        )}
      </div>
    </header>
  )
}
