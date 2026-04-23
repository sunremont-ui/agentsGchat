/**
 * Standalone дашборд для мониторинга агентов.
 * Запускается отдельно от index.js, слушает на DASHBOARD_PORT (по умолчанию 3001).
 */
import { config } from 'dotenv'
config()
import Fastify from 'fastify'
import pg from 'pg'
import fs from 'fs'
import path from 'path'
import { fileURLToPath } from 'url'
import { authMiddleware } from './middleware/auth.js'
import { securityMiddleware, addSecurityHeaders } from './middleware/security.js'

const { Pool, Client } = pg
const __dirname = path.dirname(fileURLToPath(import.meta.url))

const PORT = Number(process.env.DASHBOARD_PORT || 3001)
const DB_URL = process.env.DATABASE_URL

const db = DB_URL ? new Pool({ connectionString: DB_URL }) : null

const app = Fastify({ logger: { level: 'warn' } })

await securityMiddleware(app)
addSecurityHeaders(app)

// Fastify бросает 400 если Content-Type: application/json, но тело пустое (DELETE без body).
// Этот парсер принимает пустое тело как {}.
app.addContentTypeParser('application/json', { parseAs: 'string' }, (req, body, done) => {
  if (!body || !body.trim()) return done(null, {})
  try { done(null, JSON.parse(body)) } catch (e) { done(e) }
})

app.setErrorHandler((error, req, reply) => {
  req.log.error({ err: error, method: req.method, url: req.url }, 'dashboard request failed')

  const statusCode = Number.isInteger(error?.statusCode) && error.statusCode >= 400
    ? error.statusCode
    : 500

  const code = statusCode >= 500 ? 'internal_error' : 'request_error'
  const message = statusCode >= 500 ? 'Internal server error' : (error?.message || 'Request failed')

  reply.code(statusCode).send({
    error: code,
    message,
    statusCode,
  })
})

app.setNotFoundHandler((req, reply) => {
  reply.code(404).send({
    error: 'not_found',
    message: 'Route not found',
    statusCode: 404,
  })
})

const ROLES = ['orchestrator', 'asr', 'ocr', 'llm', 'plan']

// ─── Dashboard HTML ───────────────────────────────────────────────────────────

const htmlPath = path.join(__dirname, 'public', 'dashboard.html')
let dashboardHtml
try {
  dashboardHtml = fs.readFileSync(htmlPath, 'utf8')
} catch (e) {
  console.error('[dashboard] не найден', htmlPath, e.message)
  dashboardHtml = '<h1>dashboard.html не найден</h1>'
}

app.get('/', async (req, reply) => {
  reply.type('text/html').send(dashboardHtml)
})

app.get('/health', async () => ({ status: 'ok', port: PORT, time: new Date() }))

// ─── Auth middleware ───────────────────────────────────────────────────────────────

app.addHook('preHandler', authMiddleware)

// ─── Require DB ───────────────────────────────────────────────────────────────

function requireDb(req, reply) {
  if (!db) {
    reply.code(503).send({
      error: 'request_error',
      message: 'DATABASE_URL is not configured',
      statusCode: 503,
    })
    return false
  }
  return true
}

// ─── Agent configs CRUD ───────────────────────────────────────────────────────

app.get('/api/admin/agents', async (req, reply) => {
  if (!requireDb(req, reply)) return
  const r = await db.query('SELECT * FROM agent_configs ORDER BY created_at ASC')
  return r.rows
})

app.post('/api/admin/agents', async (req, reply) => {
  if (!requireDb(req, reply)) return
  const { name, role, room_id = '', agent_key = '', config = {}, enabled = true } = req.body
  if (!name?.trim()) {
    return reply.code(400).send({
      error: 'request_error',
      message: 'name is required',
      statusCode: 400,
    })
  }
  if (!ROLES.includes(role)) {
    return reply.code(400).send({
      error: 'request_error',
      message: `role must be one of: ${ROLES.join(', ')}`,
      statusCode: 400,
    })
  }

  const r = await db.query(
    `INSERT INTO agent_configs(name, role, room_id, agent_key, config, enabled)
     VALUES($1,$2,$3,$4,$5,$6) RETURNING *`,
    [name.trim(), role, room_id, agent_key.trim(), JSON.stringify(config), enabled]
  )
  reply.code(201)
  return r.rows[0]
})

app.put('/api/admin/agents/:id', async (req, reply) => {
  if (!requireDb(req, reply)) return
  const { name, role, room_id = '', agent_key = '', config = {}, enabled = true } = req.body
  if (!name?.trim()) {
    return reply.code(400).send({
      error: 'request_error',
      message: 'name is required',
      statusCode: 400,
    })
  }
  if (!ROLES.includes(role)) {
    return reply.code(400).send({
      error: 'request_error',
      message: `role must be one of: ${ROLES.join(', ')}`,
      statusCode: 400,
    })
  }

  const r = await db.query(
    `UPDATE agent_configs
     SET name=$1, role=$2, room_id=$3, agent_key=$4, config=$5, enabled=$6, updated_at=NOW()
     WHERE id=$7 RETURNING *`,
    [name.trim(), role, room_id, agent_key.trim(), JSON.stringify(config), enabled, req.params.id]
  )
  if (!r.rows.length) {
    return reply.code(404).send({
      error: 'request_error',
      message: 'Agent not found',
      statusCode: 404,
    })
  }
  return r.rows[0]
})

app.delete('/api/admin/agents/:id', async (req, reply) => {
  if (!requireDb(req, reply)) return
  await db.query('DELETE FROM agent_configs WHERE id=$1', [req.params.id])
  reply.code(204).send()
})

// ─── Recent logs ──────────────────────────────────────────────────────────────

app.get('/api/admin/logs', async (req, reply) => {
  if (!requireDb(req, reply)) return
  const limit = Math.min(Number(req.query.limit) || 100, 500)
  const role = req.query.role || null
  const query = role
    ? 'SELECT * FROM agent_logs WHERE agent_role=$1 ORDER BY created_at DESC LIMIT $2'
    : 'SELECT * FROM agent_logs ORDER BY created_at DESC LIMIT $1'
  const r = await db.query(query, role ? [role, limit] : [limit])
  return r.rows.reverse()
})

// ─── SSE stream ───────────────────────────────────────────────────────────────

app.get('/api/admin/stream', async (req, reply) => {
  if (!db) {
    reply.code(503).send({
      error: 'request_error',
      message: 'DATABASE_URL is not configured',
      statusCode: 503,
    })
    return
  }

  reply.hijack()
  const res = reply.raw
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no',
  })
  res.flushHeaders?.()

  // Отправляем последние 50 событий сразу при подключении
  try {
    const backlog = await db.query(
      'SELECT * FROM agent_logs ORDER BY created_at DESC LIMIT 50'
    )
    for (const row of backlog.rows.reverse()) {
      res.write(`data: ${JSON.stringify(rowToEvent(row))}\n\n`)
    }
  } catch (e) {
    console.error('[dashboard/stream] backlog:', e.message)
  }

  // pg LISTEN для реального времени
  const pgClient = new Client({ connectionString: DB_URL })
  let alive = true

  try {
    await pgClient.connect()
    await pgClient.query('LISTEN agent_log')
  } catch (e) {
    console.error('[dashboard/stream] LISTEN:', e.message)
    res.end()
    return
  }

  pgClient.on('notification', (n) => {
    if (!alive) return
    try { res.write(`data: ${n.payload}\n\n`) } catch {}
  })

  const heartbeat = setInterval(() => {
    if (!alive) { clearInterval(heartbeat); return }
    try { res.write(': ping\n\n') } catch { alive = false }
  }, 20_000)

  req.raw.on('close', async () => {
    alive = false
    clearInterval(heartbeat)
    try { await pgClient.end() } catch {}
  })
})

// ─── Start ────────────────────────────────────────────────────────────────────

function rowToEvent(row) {
  return {
    id: row.id,
    role: row.agent_role,
    eventType: row.event_type,
    taskId: row.task_id,
    taskKind: row.task_kind,
    roomId: row.room_id,
    fromUser: row.from_user,
    outcome: row.outcome,
    ts: new Date(row.created_at).getTime(),
  }
}

await app.listen({ port: PORT, host: '0.0.0.0' })
console.log(`[dashboard] http://localhost:${PORT}`)
