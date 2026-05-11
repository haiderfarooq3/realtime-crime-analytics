import { NextResponse } from 'next/server'
import { query } from '@/lib/db/postgres'

export const dynamic = 'force-dynamic'

interface TotalCrimesRow  { total_crimes: string }
interface TotalArrestsRow { total_arrests: string }
interface ActiveAlertsRow { active_alerts: string }
interface TopTypeRow      { primary_type: string }
interface TopDistrictRow  { district: string }
interface ArrestRateRow   { arrest_rate: string }

export async function GET() {
  try {
    const [totalCrimes, totalArrests, activeAlerts, topType, topDistrict, arrestRate] =
      await Promise.allSettled([
        query<TotalCrimesRow>(`
          SELECT SUM(crime_count)::TEXT AS total_crimes
          FROM crime_trends
          WHERE dimension = 'year' AND primary_type IS NULL
        `),
        query<TotalArrestsRow>(`
          SELECT COALESCE(SUM(total_arrests), 0)::TEXT AS total_arrests
          FROM arrest_rates
          WHERE group_by = 'crime_type'
        `),
        query<ActiveAlertsRow>(`
          SELECT COUNT(*)::TEXT AS active_alerts
          FROM alerts
          WHERE alert_timestamp > NOW() - INTERVAL '1 hour'
        `),
        query<TopTypeRow>(`
          SELECT primary_type
          FROM arrest_rates
          WHERE group_by = 'crime_type'
          ORDER BY total_crimes DESC
          LIMIT 1
        `),
        query<TopDistrictRow>(`
          SELECT district::TEXT AS district
          FROM alerts
          GROUP BY district
          ORDER BY COUNT(*) DESC
          LIMIT 1
        `),
        query<ArrestRateRow>(`
          SELECT AVG(arrest_rate)::TEXT AS arrest_rate
          FROM arrest_rates
          WHERE group_by = 'crime_type'
        `),
      ])

    return NextResponse.json({
      total_crimes:     totalCrimes.status === 'fulfilled'     ? Number(totalCrimes.value[0]?.total_crimes ?? 0)   : 0,
      total_arrests:    totalArrests.status === 'fulfilled'    ? Number(totalArrests.value[0]?.total_arrests ?? 0) : 0,
      arrest_rate:      arrestRate.status === 'fulfilled'      ? Number(arrestRate.value[0]?.arrest_rate ?? 0)     : 0,
      active_alerts:    activeAlerts.status === 'fulfilled'    ? Number(activeAlerts.value[0]?.active_alerts ?? 0) : 0,
      top_crime_type:   topType.status === 'fulfilled'         ? (topType.value[0]?.primary_type ?? 'N/A')        : 'N/A',
      hottest_district: topDistrict.status === 'fulfilled' && topDistrict.value[0]?.district
        ? Number(topDistrict.value[0].district)
        : null,
    })
  } catch (err) {
    console.error('[api/kpis]', err)
    return NextResponse.json(
      { error: 'Unable to load KPI data', status: 'no_data' },
      { status: 503 },
    )
  }
}
