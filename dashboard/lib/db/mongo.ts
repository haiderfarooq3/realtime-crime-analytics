import { MongoClient, type Db } from 'mongodb'

// Singleton MongoClient — reused across hot-reloads in dev
declare global {
  // eslint-disable-next-line no-var
  var _mongoClient: MongoClient | undefined
}

let client: MongoClient | null = null

function getClient(): MongoClient {
  const uri = process.env.MONGODB_URI
  if (!uri) {
    throw new Error('MONGODB_URI environment variable is not set')
  }
  if (process.env.NODE_ENV === 'development') {
    if (!global._mongoClient) {
      global._mongoClient = new MongoClient(uri)
    }
    return global._mongoClient
  }
  if (!client) {
    client = new MongoClient(uri)
  }
  return client
}

export async function getMongoDb(): Promise<Db> {
  const c = getClient()
  await c.connect()
  return c.db('crime_analytics_db')
}

export async function ping(): Promise<boolean> {
  try {
    const db = await getMongoDb()
    await db.admin().ping()
    return true
  } catch {
    return false
  }
}
