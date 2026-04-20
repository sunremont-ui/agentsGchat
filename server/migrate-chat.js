import { config } from 'dotenv'
config()
import pg from 'pg'
const { Pool } = pg
const db = new Pool({ connectionString: process.env.DATABASE_URL })

await db.query(`
  CREATE TABLE IF NOT EXISTS conversations (
    id SERIAL PRIMARY KEY,
    created_at TIMESTAMPTZ DEFAULT NOW()
  )
`)

await db.query(`
  CREATE TABLE IF NOT EXISTS messages (
    id SERIAL PRIMARY KEY,
    conversation_id INTEGER REFERENCES conversations(id),
    role VARCHAR(20) NOT NULL,
    text TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
  )
`)

console.log('done')
await db.end()
