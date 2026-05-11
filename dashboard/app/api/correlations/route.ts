import { NextResponse, type NextRequest } from 'next/server'
import { query } from '@/lib/db/postgres'
import type { CorrelationRow } from '@/lib/api/types'

export const dynamic = 'force-dynamic'

const nameMap: Record<string, string> = {
  VIOLENCE_VS_ARREST: 'violence_vs_arrest_rate_by_district',
  OFFENDER_VS_CRIME:  'offender_density_vs_crime_rate_by_community_area',
}

export async function GET(req: NextRequest) {
  const { searchParams } = new URL(req.url)
  const nameKey  = (searchParams.get('name') ?? 'VIOLENCE_VS_ARREST').toUpperCase()
  const corrName = nameMap[nameKey]

  try {
    const where = corrName
      ? `WHERE correlation_name = $1`
      : ''
    const params = corrName ? [corrName] : []

    const rows = await query<CorrelationRow>(`
      SELECT correlation_name, group_by, group_value,
             metric_a_name, metric_a_value, metric_b_name, metric_b_value, pearson_r
      FROM correlations
      ${where}
      ORDER BY group_value ASC
    `, params)

    return NextResponse.json(rows)
  } catch (err) {
    console.error('[api/correlations]', err)
    return NextResponse.json(
      { error: 'Unable to load correlation data', status: 'no_data' },
      { status: 503 },
    )
  }
}
