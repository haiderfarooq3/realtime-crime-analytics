import { NextResponse, type NextRequest } from 'next/server'
import { query } from '@/lib/db/postgres'

export const dynamic = 'force-dynamic'

type Period = 'YEAR' | 'MONTH' | 'DAY_OF_WEEK' | 'HOUR'

const periodMap: Record<Period, string> = {
  YEAR:        'year',
  MONTH:       'month',
  DAY_OF_WEEK: 'day_of_week',
  HOUR:        'hour',
}

interface TrendRow {
  dimension_value: string
  crime_count:     string
}

export async function GET(req: NextRequest) {
  const { searchParams } = new URL(req.url)
  const period = (searchParams.get('period') ?? 'YEAR').toUpperCase() as Period
  const dimension = periodMap[period] ?? 'year'

  try {
    const rows = await query<TrendRow>(`
      SELECT dimension_value, SUM(crime_count)::TEXT AS crime_count
      FROM crime_trends
      WHERE dimension = $1 AND primary_type IS NULL
      GROUP BY dimension_value
      ORDER BY dimension_value ASC
    `, [dimension])

    const data = rows.map((r) => ({
      label: r.dimension_value,
      count: Number(r.crime_count),
    }))

    return NextResponse.json(data)
  } catch (err) {
    console.error('[api/trends]', err)
    return NextResponse.json(
      { error: 'Unable to load trend data', status: 'no_data' },
      { status: 503 },
    )
  }
}
