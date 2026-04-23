import { config } from 'dotenv'
config()
import pg from 'pg'

const { Client } = pg
const client = new Client({ connectionString: process.env.DATABASE_URL })
await client.connect()

await client.query(`
  CREATE TABLE IF NOT EXISTS agent_configs (
    id        SERIAL PRIMARY KEY,
    name      TEXT NOT NULL,
    role      TEXT NOT NULL,
    room_id   TEXT DEFAULT '',
    config    JSONB DEFAULT '{}',
    enabled   BOOLEAN DEFAULT true,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
  )
`)

await client.query(`
  CREATE TABLE IF NOT EXISTS agent_logs (
    id         BIGSERIAL PRIMARY KEY,
    agent_role TEXT,
    event_type TEXT,
    task_id    TEXT,
    task_kind  TEXT,
    room_id    TEXT,
    from_user  TEXT,
    outcome    TEXT,
    details    JSONB DEFAULT '{}',
    created_at TIMESTAMPTZ DEFAULT NOW()
  )
`)

await client.query(`
  CREATE INDEX IF NOT EXISTS agent_logs_created_at_idx ON agent_logs(created_at DESC)
`)

await client.query(`
  ALTER TABLE agent_configs ADD COLUMN IF NOT EXISTS agent_key TEXT DEFAULT ''
`)

console.log('[migrate-agents] таблицы agent_configs и agent_logs созданы')
await client.end()
