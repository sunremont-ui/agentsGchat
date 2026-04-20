import { config } from 'dotenv'
config()
import pg from 'pg'
const { Pool } = pg
const db = new Pool({ connectionString: process.env.DATABASE_URL })

await db.query('ALTER TABLE thoughts DROP COLUMN embedding')
await db.query('ALTER TABLE thoughts ADD COLUMN embedding vector(768)')
console.log('done')
await db.end()