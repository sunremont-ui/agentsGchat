import { config } from 'dotenv'
config()
import pg from 'pg'
const { Pool } = pg
const db = new Pool({ connectionString: process.env.DATABASE_URL })

await db.query('DELETE FROM messages')
await db.query('DELETE FROM conversations')
await db.query('DELETE FROM thoughts')

console.log('История очищена')
await db.end()