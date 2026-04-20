import { config } from 'dotenv'
config()
import pg from 'pg'
const { Pool } = pg
const db = new Pool({ connectionString: process.env.DATABASE_URL })

const r = await db.query(
  'SELECT id, text, embedding IS NOT NULL as has_embedding FROM thoughts ORDER BY created_at DESC LIMIT 5'
)
console.log(r.rows)
await db.end()