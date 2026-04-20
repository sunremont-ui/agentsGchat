import Fastify from 'fastify'
import multipart from '@fastify/multipart'
import { config } from 'dotenv'
import pg from 'pg'
import audioRoutes from './routes/audio.js'
import chatRoutes from './routes/chat.js'


config()

const app = Fastify({ logger: true })
const { Pool } = pg

await app.register(chatRoutes, { prefix: '/api' })

export const db = new Pool({ connectionString: process.env.DATABASE_URL })

await app.register(multipart, { limits: { fileSize: 50 * 1024 * 1024 } })

await app.register(audioRoutes, { prefix: '/api' })

app.get('/health', async () => ({ status: 'ok', time: new Date() }))

await app.listen({ port: process.env.PORT || 3000, host: '0.0.0.0' })

