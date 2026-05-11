'use client'

import useSWR from 'swr'

interface UsePollingOptions<T> {
  fetcher:   () => Promise<T>
  interval?: number
  enabled?:  boolean
}

export function usePolling<T>({
  fetcher,
  interval = 5_000,
  enabled  = true,
}: UsePollingOptions<T>) {
  const key = enabled ? fetcher.toString() : null

  const { data, error, isLoading, mutate } = useSWR<T>(
    key,
    fetcher,
    {
      refreshInterval:       enabled ? interval : 0,
      revalidateOnFocus:     false,
      revalidateOnReconnect: true,
      dedupingInterval:      1_000,
    },
  )

  return {
    data,
    error,
    isLoading,
    refresh: mutate,
  }
}
