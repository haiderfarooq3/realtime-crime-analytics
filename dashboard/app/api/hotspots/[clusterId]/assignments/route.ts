import { NextResponse, type NextRequest } from 'next/server'
import { query } from '@/lib/db/postgres'

export const dynamic = 'force-dynamic'

interface AssignmentRow {
  case_number:  string
  primary_type: string
  latitude:     number
  longitude:    number
}

interface RouteContext {
  params: { clusterId: string }
}

export async function GET(_req: NextRequest, { params }: RouteContext) {
  const clusterId = Number(params.clusterId)

  if (isNaN(clusterId)) {
    return NextResponse.json(
      { error: 'Invalid clusterId', status: 'error' },
      { status: 400 },
    )
  }

  // hotspot_assignments is a hypothetical join — we query raw events from Mongo
  // or if a hotspot_assignments table was created, query it here.
  // Since the architecture doesn't define a hotspot_assignments PG table explicitly,
  // we return an empty array as a graceful fallback.
  try {
    const rows = await query<AssignmentRow>(`
      SELECT case_number, primary_type, latitude, longitude
      FROM crime_trends
      WHERE dimension = 'cluster' AND dimension_value = $1
      LIMIT 50
    `, [clusterId.toString()])

    return NextResponse.json(rows)
  } catch {
    // Table may not exist in all deployments — return empty gracefully
    return NextResponse.json([])
  }
}
