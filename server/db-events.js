import { config } from 'dotenv'
config()
import pg from 'pg'

const { Pool } = pg
let pool = null

function getPool() {
  if (!pool) pool = new Pool({ connectionString: process.env.DATABASE_URL })
  return pool
}

/**
 * Записывает событие агента в agent_logs и уведомляет через pg_notify.
 * Никогда не бросает исключения — логирование не должно ронять агентов.
 */
export async function logAgentEvent({
  role = 'unknown',
  eventType,
  taskId = null,
  taskKind = null,
  roomId = null,
  fromUser = null,
  outcome = null,
  details = {},
}) {
  if (!process.env.DATABASE_URL) return
  try {
    const db = getPool()
    await db.query(
      `INSERT INTO agent_logs(agent_role, event_type, task_id, task_kind, room_id, from_user, outcome, details)
       VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
      [role, eventType, taskId, taskKind, roomId, fromUser, outcome, JSON.stringify(details)]
    )
    const payload = JSON.stringify({ role, eventType, taskId, taskKind, roomId, fromUser, outcome, ts: Date.now() })
    await db.query(`SELECT pg_notify('agent_log', $1)`, [payload])
  } catch (e) {
    console.error('[db-events]', e.message)
  }
}
