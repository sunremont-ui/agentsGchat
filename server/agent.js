import { config } from 'dotenv'
config()
import { io } from 'socket.io-client'
import pg from 'pg'
import { getEmbedding, findSimilar } from './services/embeddings.js'

const { Pool } = pg
const db = new Pool({ connectionString: process.env.DATABASE_URL })

const AGENT_KEY    = process.env.AGENT_KEY
const API_URL      = process.env.AGENT_API_URL   // https://gchatai.ru
const ROOM_ID      = process.env.AGENT_ROOM_ID
const USERNAME     = process.env.AGENT_USERNAME || 'Second Brain'
const OLLAMA_URL   = process.env.OLLAMA_URL   || 'http://localhost:11434'
const OLLAMA_MODEL = process.env.OLLAMA_MODEL || 'llama3.2'

if (!AGENT_KEY || !API_URL || !ROOM_ID) {
  console.error('[agent] Нужны AGENT_KEY, AGENT_API_URL, AGENT_ROOM_ID')
  process.exit(1)
}

const SYSTEM_PROMPT = `Ты ИИ-ассистент в чате. У тебя есть доступ к базе знаний пользователей.
Используй релевантные записи из базы знаний чтобы давать точные и полезные ответы.
Если в базе нет нужной информации — отвечай на основе своих знаний.
Отвечай на русском языке. Будь лаконичен.`

// ── Ollama ────────────────────────────────────────────────────────────────────

async function askOllama(history, context) {
  const messages = history.map(m => ({
    role: m.isAgent ? 'assistant' : 'user',
    content: m.isAgent ? m.text : `${m.username}: ${m.text}`,
  }))

  if (context) {
    const last = messages[messages.length - 1]
    last.content = `${context}\n\n${last.content}`
  }

  const res = await fetch(`${OLLAMA_URL}/api/chat`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      model: OLLAMA_MODEL,
      messages: [{ role: 'system', content: SYSTEM_PROMPT }, ...messages],
      stream: false,
    }),
  })

  const data = await res.json()
  return data.message.content
}

// ── History via HTTP ──────────────────────────────────────────────────────────

async function getHistory(limit = 20) {
  const res = await fetch(`${API_URL}/api/agent/messages/${ROOM_ID}?limit=${limit}`, {
    headers: { 'X-Agent-Key': AGENT_KEY },
  })
  if (!res.ok) throw new Error(`history → ${res.status}`)
  return res.json()
}

// ── Core: обработка одного сообщения ─────────────────────────────────────────

const processing = new Set()
let socket = null

async function handleMessage(msg) {
  if (msg.isAgent) return
  if (processing.has(msg.id)) return
  processing.add(msg.id)

  try {
    console.log(`[agent] ${msg.action || 'msg'} от ${msg.username}: ${msg.text.slice(0, 80)}`)

    const [history, embedding] = await Promise.all([
      getHistory(20),
      getEmbedding(msg.text),
    ])

    const similar = await findSimilar(db, embedding, 5)

    let context = ''
    if (similar.length > 0) {
      context = 'Релевантные записи из базы знаний:\n'
      similar.forEach((t, i) => {
        context += `${i + 1}. "${t.text.trim()}"\n`
      })
    }

    const fullHistory = [
      ...history.filter(m => m.id !== msg.id),
      msg,
    ].sort((a, b) => a.createdAt - b.createdAt)

    const reply = await askOllama(fullHistory, context)
    socket.emit('agent:reply', { text: reply })

    console.log(`[agent] ответил: ${reply.slice(0, 80)}`)
  } catch (e) {
    console.error('[agent] ошибка обработки:', e.message)
  } finally {
    setTimeout(() => processing.delete(msg.id), 60_000)
  }
}

// ── Socket.IO ─────────────────────────────────────────────────────────────────

console.log(`[agent] старт → комната ${ROOM_ID}, модель ${OLLAMA_MODEL}`)

socket = io(API_URL, {
  reconnection: true,
  reconnectionDelay: 3000,
  auth: { key: AGENT_KEY },
})

socket.on('connect', () => {
  console.log('[agent] WS подключён')
})

socket.on('queue:drain', async (messages) => {
  console.log(`[agent] очередь: ${messages.length} сообщений`)
  for (const msg of messages) await handleMessage(msg)
})

socket.on('agent:message', (msg) => {
  handleMessage(msg)
})

socket.on('disconnect', () => console.log('[agent] WS отключён, жду реконнект...'))
socket.on('connect_error', (e) => console.error('[agent] WS ошибка:', e.message))
