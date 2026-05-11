'use client'

import {
  createContext,
  useContext,
  useState,
  type HTMLAttributes,
  type ButtonHTMLAttributes,
  type ReactNode,
} from 'react'
import { clsx } from 'clsx'

interface TabsContextValue {
  active: string
  setActive: (id: string) => void
}

const TabsCtx = createContext<TabsContextValue>({
  active:    '',
  setActive: () => undefined,
})

interface TabsProps {
  defaultValue: string
  children: ReactNode
  className?: string
}

export function Tabs({ defaultValue, children, className }: TabsProps) {
  const [active, setActive] = useState(defaultValue)
  return (
    <TabsCtx.Provider value={{ active, setActive }}>
      <div className={className}>{children}</div>
    </TabsCtx.Provider>
  )
}

export function TabsList({ className, ...props }: HTMLAttributes<HTMLDivElement>) {
  return (
    <div
      className={clsx(
        'inline-flex items-center gap-1 p-1 rounded bg-graphite-900 border border-graphite-700',
        className,
      )}
      {...props}
    />
  )
}

interface TabsTriggerProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  value: string
}

export function TabsTrigger({ value, className, children, ...props }: TabsTriggerProps) {
  const { active, setActive } = useContext(TabsCtx)
  const isActive = active === value
  return (
    <button
      onClick={() => setActive(value)}
      className={clsx(
        'px-3 py-1.5 text-sm rounded transition-colors duration-100 cursor-pointer',
        isActive
          ? 'bg-graphite-700 text-graphite-100 shadow-sm'
          : 'text-graphite-400 hover:text-graphite-200',
        className,
      )}
      {...props}
    >
      {children}
    </button>
  )
}

interface TabsContentProps extends HTMLAttributes<HTMLDivElement> {
  value: string
}

export function TabsContent({ value, className, ...props }: TabsContentProps) {
  const { active } = useContext(TabsCtx)
  if (active !== value) return null
  return <div className={clsx('animate-fade-in', className)} {...props} />
}
