import pg from 'pg'
import { authMiddleware, requireRole, isAdminKey } from '../middleware/auth.js'
import { db } from '../db.js'

const { Client } = pg
const ROLES = ['orchestrator', 'asr', 'ocr', 'llm', 'plan']

function badRequest(reply, message) {
  return reply.code(400).send({
    error: 'request_error',
    message,
    statusCode: 400,
  })
}

export default async function adminRoutes(app) {

  // All admin routes require authentication + admin role
  app.addHook('preHandler', async (req, reply) => {
    await authMiddleware(req, reply)
    if (reply.sent) return
    
    const apiKey = req.headers['x-api-key']
    if (!isAdminKey(apiKey)) {
      reply.code(403).send({
        error: 'forbidden',
        message: 'Admin role required',
        statusCode: 403,
      })
      return
    }
  })

  app.get('/admin/agents', async () => {
    const r = await db.query('SELECT * FROM agent_configs ORDER BY created_at ASC')
    return r.rows
  })

  app.post('/admin/agents', async (req, reply) => {
    const { name, role, room_id = '', agent_key = '', config = {}, enabled = true } = req.body

    if (!name?.trim()) return badRequest(reply, 'name is required')
    if (!ROLES.includes(role)) return badRequest(reply, `role must be one of: ${ROLES.join(', ')}`)

    const r = await db.query(
      `INSERT INTO agent_configs(name, role, room_id, agent_key, config, enabled)
       VALUES($1,$2,$3,$4,$5,$6) RETURNING *`,
      [name.trim(), role, room_id, agent_key.trim(), JSON.stringify(config), enabled]
    )
    reply.code(201)
    return r.rows[0]
  })

  app.put('/admin/agents/:id', async (req, reply) => {
    const { name, role, room_id = '', agent_key = '', config = {}, enabled = true } = req.body

    if (!name?.trim()) return badRequest(reply, 'name is required')
    if (!ROLES.includes(role)) return badRequest(reply, `role must be one of: ${ROLES.join(', ')}`)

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

  app.delete('/admin/agents/:id', async (req, reply) => {
    await db.query('DELETE FROM agent_configs WHERE id=$1', [req.params.id])
    reply.code(204).send()
  })

  app.get('/admin/logs', async (req) => {
    const limit = Math.min(Number(req.query.limit) || 100, 500)
    const role = req.query.role || null
    const query = role
      ? 'SELECT * FROM agent_logs WHERE agent_role=$1 ORDER BY created_at DESC LIMIT $2'
      : 'SELECT * FROM agent_logs ORDER BY created_at DESC LIMIT $1'
    const params = role ? [role, limit] : [limit]
    const r = await db.query(query, params)
    return r.rows.reverse()
  })

  app.get('/admin/stream', async (req, reply) => {
    reply.hijack()

    const res = reply.raw
    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
    })
    res.flushHeaders?.()

    try {
      const backlog = await db.query('SELECT * FROM agent_logs ORDER BY created_at DESC LIMIT 50')
      for (const row of backlog.rows.reverse()) {
        const data = JSON.stringify(rowToEvent(row))
        res.write(`data: ${data}\n\n`)
      }
    } catch (e) {
      app.log.error('[admin/stream] backlog error: ' + e.message)
    }

    const pgClient = new Client({ connectionString: process.env.DATABASE_URL })
    try {
      await pgClient.connect()
      await pgClient.query('LISTEN agent_log')
    } catch (e) {
      app.log.error('[admin/stream] LISTEN error: ' + e.message)
      res.end()
      return
    }

    pgClient.on('notification', (n) => {
      try {
        res.write(`data: ${n.payload}\n\n`)
      } catch {
        // client disconnected
      }
    })

    const heartbeat = setInterval(() => {
      try { res.write(': ping\n\n') } catch { clearInterval(heartbeat) }
    }, 15000)

    req.raw.on('close', async () => {
      clearInterval(heartbeat)
      try { await pgClient.end() } catch {}
    })
  })
}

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
