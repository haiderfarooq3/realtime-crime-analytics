'use client'

interface LivePulseProps {
  label?: string
}

export function LivePulse({ label = 'Live' }: LivePulseProps) {
  return (
    <span className="inline-flex items-center gap-2">
      {/* Dual-ring pulse — the ONE flashy element */}
      <span className="relative flex h-3 w-3">
        <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-oxblood-400 opacity-50" />
        <span className="relative inline-flex rounded-full h-3 w-3 bg-oxblood-500" />
      </span>
      <span className="text-xs font-mono text-oxblood-300 uppercase tracking-widest">
        {label}
      </span>
    </span>
  )
}
