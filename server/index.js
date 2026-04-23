import Fastify from 'fastify'
import multipart from '@fastify/multipart'
import { securityMiddleware, addSecurityHeaders } from './middleware/security.js'
import audioRoutes from './routes/audio.js'
import chatRoutes from './routes/chat.js'
import adminRoutes from './routes/admin.js'

const app = Fastify({ logger: true })

await securityMiddleware(app)
addSecurityHeaders(app)

app.addContentTypeParser('application/json', { parseAs: 'string' }, (req, body, done) => {
  if (!body || !body.trim()) return done(null, {})
  try { done(null, JSON.parse(body)) } catch (e) { done(e) }
})

app.setErrorHandler((error, req, reply) => {
  req.log.error({ err: error, method: req.method, url: req.url }, 'request failed')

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

await app.register(multipart, { limits: { fileSize: 50 * 1024 * 1024 } })
await app.register(chatRoutes, { prefix: '/api' })
await app.register(audioRoutes, { prefix: '/api' })
await app.register(adminRoutes, { prefix: '/api' })

app.get('/health', async () => ({ status: 'ok', time: new Date() }))

await app.listen({ port: process.env.PORT || 3002, host: '0.0.0.0' })

