import { NextResponse } from 'next/server'
import { ping as pgPing }    from '@/lib/db/postgres'
import { ping as mongoPing } from '@/lib/db/mongo'

export const dynamic = 'force-dynamic'

export async function GET() {
  const [postgres, mongo] = await Promise.allSettled([pgPing(), mongoPing()])
  return NextResponse.json({
    postgres: postgres.status === 'fulfilled' && postgres.value,
    mongo:    mongo.status === 'fulfilled'    && mongo.value,
  })
}
