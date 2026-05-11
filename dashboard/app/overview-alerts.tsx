import { Card, CardHeader, CardTitle, CardBody } from '@/components/ui/card'
import { LivePulse }  from '@/components/alerts/live-pulse'
import { AlertList }  from '@/components/alerts/alert-list'
import { fetchers }   from '@/lib/api/fetchers'
import { isApiError } from '@/lib/api/types'

export async function OverviewAlerts() {
  let alerts = []

  try {
    const result = await fetchers.alerts()
    if (!isApiError(result)) alerts = result.slice(0, 12)
  } catch {
    alerts = []
  }

  return (
    <Card className="h-full animate-fade-up opacity-0" style={{ animationDelay: '120ms', animationFillMode: 'forwards' }}>
      <CardHeader>
        <CardTitle>Recent Alerts</CardTitle>
        <LivePulse />
      </CardHeader>
      <CardBody className="overflow-y-auto max-h-[320px] p-0 px-4 pb-4">
        <AlertList alerts={alerts} compact />
      </CardBody>
    </Card>
  )
}
