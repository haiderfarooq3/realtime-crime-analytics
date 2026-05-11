'use client'

import { useState } from 'react'
import Link from 'next/link'
import { usePathname } from 'next/navigation'
import { clsx } from 'clsx'
import {
  LayoutDashboard,
  Bell,
  TrendingUp,
  MapPin,
  Zap,
  GitCompare,
  UserCheck,
  Users,
} from 'lucide-react'

const navItems = [
  { href: '/',              icon: LayoutDashboard, label: 'Overview'        },
  { href: '/alerts',        icon: Bell,            label: 'Live Alerts'     },
  { href: '/trends',        icon: TrendingUp,      label: 'Crime Trends'    },
  { href: '/hotspots',      icon: MapPin,          label: 'Hotspot Map'     },
  { href: '/violence',      icon: Zap,             label: 'Violence'        },
  { href: '/correlations',  icon: GitCompare,      label: 'Correlations'   },
  { href: '/arrests',       icon: UserCheck,       label: 'Arrest Rates'   },
  { href: '/offenders',     icon: Users,           label: 'Sex Offenders'  },
]

export function Sidebar() {
  const [expanded, setExpanded] = useState(false)
  const pathname = usePathname()

  return (
    <aside
      onMouseEnter={() => setExpanded(true)}
      onMouseLeave={() => setExpanded(false)}
      className={clsx(
        'fixed left-0 top-0 bottom-0 z-40 flex flex-col',
        'border-r border-graphite-700 bg-graphite-900',
        'transition-all duration-200 ease-out overflow-hidden',
        expanded ? 'w-[220px]' : 'w-14',
      )}
    >
      {/* Logo mark */}
      <div className="flex items-center h-14 px-3.5 border-b border-graphite-700 shrink-0">
        <div className="flex items-center gap-3 min-w-0">
          <span className="w-7 h-7 rounded flex items-center justify-center bg-oxblood-700 shrink-0">
            <svg width="14" height="14" viewBox="0 0 14 14" fill="none">
              <circle cx="7" cy="7" r="5.5" stroke="#f87171" strokeWidth="1.5"/>
              <circle cx="7" cy="7" r="2" fill="#f87171"/>
            </svg>
          </span>
          {expanded && (
            <span className="text-xs font-semibold tracking-widest text-graphite-200 uppercase whitespace-nowrap animate-fade-in">
              CrimeWatch
            </span>
          )}
        </div>
      </div>

      {/* Nav items */}
      <nav className="flex-1 flex flex-col gap-0.5 py-3 px-2">
        {navItems.map(({ href, icon: Icon, label }) => {
          const isActive = pathname === href
          return (
            <Link
              key={href}
              href={href}
              className={clsx(
                'flex items-center gap-3 h-9 px-2.5 rounded transition-colors duration-100',
                isActive
                  ? 'bg-graphite-700 text-graphite-100'
                  : 'text-graphite-400 hover:bg-graphite-800 hover:text-graphite-200',
              )}
            >
              <Icon
                size={16}
                className={clsx(
                  'shrink-0',
                  isActive ? 'text-teal-400' : 'text-current',
                )}
              />
              {expanded && (
                <span className="text-sm whitespace-nowrap animate-fade-in">
                  {label}
                </span>
              )}
            </Link>
          )
        })}
      </nav>

      {/* Bottom version */}
      {expanded && (
        <div className="px-4 pb-4 animate-fade-in">
          <span className="text-2xs text-graphite-500 font-mono">v1.0 · Chicago PD</span>
        </div>
      )}
    </aside>
  )
}
