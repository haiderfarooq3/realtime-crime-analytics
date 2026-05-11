import { TrendChart } from '@/components/charts/trend-chart'
import { Card, CardHeader, CardTitle, CardBody } from '@/components/ui/card'
import { fetchers } from '@/lib/api/fetchers'
import { isApiError } from '@/lib/api/types'

export async function OverviewTrend() {
  let data: { label: string; count: number }[] = []

  try {
    const result = await fetchers.trends('YEAR')
    if (!isApiError(result)) data = result
  } catch {
    data = []
  }

  return (
    <Card className="h-full animate-fade-up opacity-0" style={{ animationDelay: '80ms', animationFillMode: 'forwards' }}>
      <CardHeader>
        <CardTitle>Crime Volume by Year</CardTitle>
        <span className="text-2xs font-mono text-graphite-600">2001–present</span>
      </CardHeader>
      <CardBody>
        <TrendChart data={data} height={280} />
      </CardBody>
    </Card>
  )
}
