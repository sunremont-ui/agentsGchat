import { config } from 'dotenv'
config()
import pg from 'pg'

const { Pool } = pg
const db = new Pool({ connectionString: process.env.DATABASE_URL })

await db.query(`CREATE EXTENSION IF NOT EXISTS vector`)

await db.query(`
  CREATE TABLE IF NOT EXISTS thoughts (
    id SERIAL PRIMARY KEY,
    text TEXT NOT NULL,
    audio_size INTEGER,
    embedding vector(768),
    created_at TIMESTAMPTZ DEFAULT NOW()
  )
`)

await db.query(`
  CREATE INDEX IF NOT EXISTS thoughts_embedding_idx
  ON thoughts USING ivfflat (embedding vector_cosine_ops)
  WITH (lists = 100)
`)

await db.query(`
  CREATE TABLE IF NOT EXISTS conversations (
    id SERIAL PRIMARY KEY,
    created_at TIMESTAMPTZ DEFAULT NOW()
  )
`)

await db.query(`
  CREATE TABLE IF NOT EXISTS messages (
    id SERIAL PRIMARY KEY,
    conversation_id INTEGER REFERENCES conversations(id) ON DELETE CASCADE,
    role VARCHAR(20) NOT NULL,
    text TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
  )
`)

await db.query(`
  CREATE INDEX IF NOT EXISTS messages_conversation_idx
  ON messages (conversation_id, created_at ASC)
`)

console.log('[db] База готова')
await db.end()
