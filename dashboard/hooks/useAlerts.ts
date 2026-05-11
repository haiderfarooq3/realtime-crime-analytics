'use client'

import { usePolling } from './usePolling'
import { fetchers }   from '@/lib/api/fetchers'
import type { Alert } from '@/lib/api/types'

interface UseAlertsOptions {
  severity?: string
  district?: string
  interval?: number
}

export function useAlerts({
  severity,
  district,
  interval = 5_000,
}: UseAlertsOptions = {}) {
  return usePolling<Alert[]>({
    fetcher:  () => fetchers.alerts({ severity, district }),
    interval,
  })
}
