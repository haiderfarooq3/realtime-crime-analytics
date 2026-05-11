import { NextResponse, type NextRequest } from 'next/server'
import { query } from '@/lib/db/postgres'
import type { ArrestRate } from '@/lib/api/types'

export const dynamic = 'force-dynamic'

const dimensionMap: Record<string, string> = {
  TYPE:     'crime_type',
  DISTRICT: 'district',
  RACE:     'race',
}

export async function GET(req: NextRequest) {
  const { searchParams } = new URL(req.url)
  const dim      = (searchParams.get('dimension') ?? 'TYPE').toUpperCase()
  const groupBy  = dimensionMap[dim] ?? 'crime_type'

  try {
    const rows = await query<ArrestRate>(`
      SELECT group_by, group_value, total_crimes, total_arrests, arrest_rate
      FROM arrest_rates
      WHERE group_by = $1
      ORDER BY arrest_rate DESC
      LIMIT 20
    `, [groupBy])

    return NextResponse.json(rows)
  } catch (err) {
    console.error('[api/arrests]', err)
    return NextResponse.json(
      { error: 'Unable to load arrest data', status: 'no_data' },
      { status: 503 },
    )
  }
}
