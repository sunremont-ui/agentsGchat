import { config } from 'dotenv'
config()
import { io } from 'socket.io-client'
import pg from 'pg'
import fs from 'fs'
import path from 'path'
import { getEmbedding, findSimilar } from './services/embeddings.js'
import {
  buildMediaTaskPayload,
  buildLlmTaskPayload,
  buildPlanTaskPayload,
  buildRunKey,
  buildTaskId,
  isImageMessage,
  classifyByKeywords,
} from './orchestrator-tasks.js'
import { fetchChatFile, transcribeWithWhisper } from './media-ingest.js'
import { createRunKeyIndex } from './orchestrator-idempotency.js'
import { postAgentReply } from './agent-transport.js'
import { logAgentEvent } from './db-events.js'

/**
 * Оркестратор — основной агент в пользовательских комнатах (Chat API / WS).
 * Субагенты (ASR/OCR/LLM) не обязаны быть в тех же комнатах: достаточно ключа и
 * доставки ответа через POST /api/agent/reply (см. subagent-worker.js, agent-transport.js).
 * Задачи им шлём в «служебные» id комнат SUBAGENT_*_ROOM или в inbox + HTTP-очередь.
 *
 * Целевая схема: Chat API → Оркестратор → Research/Code/Business/Local… → Logger → Chat API.
 */

const MESSAGES_FILE = process.env.MESSAGES_FILE || '/app/data/messages.jsonl'
fs.mkdirSync(path.dirname(MESSAGES_FILE), { recursive: true })

let AGENT_KEY = process.env.AGENT_KEY
let ROOM_ID = process.env.AGENT_ROOM_ID
const API_URL = process.env.AGENT_API_URL
const OLLAMA_URL = process.env.OLLAMA_URL || 'http://localhost:11434'
const OLLAMA_MODEL = process.env.OLLAMA_MODEL || 'llama3.2'
const WHISPER_URL = process.env.WHISPER_URL || 'http://localhost:9000'
const ORCHESTRATOR_MODE = process.env.ORCHESTRATOR_MODE !== 'off'
const ORCHESTRATOR_STRICT = process.env.ORCHESTRATOR_STRICT === 'on'
const ORCHESTRATOR_PROMPT_VERSION = process.env.ORCHESTRATOR_PROMPT_VERSION || '1'
const SUBAGENT_ASR_ROOM = process.env.SUBAGENT_ASR_ROOM?.trim() || ''
const SUBAGENT_OCR_ROOM = process.env.SUBAGENT_OCR_ROOM?.trim() || ''
const SUBAGENT_LLM_ROOM = process.env.SUBAGENT_LLM_ROOM?.trim() || ''
const SUBAGENT_PLANNER_ROOM = process.env.SUBAGENT_PLANNER_ROOM?.trim() || ''

function parseSubagentRoutes() {
  const raw = process.env.SUBAGENT_ROUTES
  if (!raw) return []
  try {
    const parsed = JSON.parse(raw)
    if (!Array.isArray(parsed)) return []
    return parsed
      .filter((r) => r?.intent && r?.roomId)
      .map((r) => ({
        intent: String(r.intent).trim(),
        roomId: String(r.roomId).trim(),
        description: String(r.description || '').trim(),
        keywords: Array.isArray(r.keywords) ? r.keywords.map(String) : undefined,
      }))
  } catch (e) {
    console.error('[agent] SUBAGENT_ROUTES JSON невалиден:', e.message)
    return []
  }
}

const SUBAGENT_ROUTES = parseSubagentRoutes()

if (ORCHESTRATOR_STRICT && ORCHESTRATOR_MODE && !SUBAGENT_LLM_ROOM) {
  console.warn('[agent] ORCHESTRATOR_STRICT=on без SUBAGENT_LLM_ROOM — текстовые ответы будут недоступны')
}

const { Pool } = pg
const db = new Pool({ connectionString: process.env.DATABASE_URL })

// Загружаем конфиг из БД (приоритет над env vars)
if (process.env.DATABASE_URL) {
  try {
    const r = await db.query(
      `SELECT agent_key, room_id FROM agent_configs
       WHERE role = 'orchestrator' AND enabled = true
       ORDER BY updated_at DESC LIMIT 1`
    )
    if (r.rows.length) {
      const row = r.rows[0]
      if (row.agent_key?.trim()) {
        AGENT_KEY = row.agent_key.trim()
        console.log('[agent] API ключ загружен из БД')
      }
      if (row.room_id?.trim()) {
        ROOM_ID = row.room_id.trim()
        console.log('[agent] Room ID загружен из БД:', ROOM_ID)
      }
    }
  } catch (e) {
    console.error('[agent] не удалось загрузить конфиг из БД:', e.message)
  }
}

if (!AGENT_KEY || !API_URL) {
  console.error('[agent] Нужны AGENT_KEY и AGENT_API_URL (задайте в .env или создайте агента в дашборде)')
  process.exit(1)
}
const runKeyIndex = createRunKeyIndex(MESSAGES_FILE)
const inFlight = new Set()

function appendMessage(msg, transcription) {
  const record = {
    type: 'message',
    id: msg.id,
    roomId: msg.roomId,
    username: msg.username,
    messageType: msg.type,
    text: transcription || msg.text,
    originalText: transcription ? msg.text : undefined,
    createdAt: msg.createdAt || Date.now(),
    savedAt: Date.now(),
  }
  fs.appendFileSync(MESSAGES_FILE, JSON.stringify(record) + '\n')
}

function appendRouteEvent(event) {
  const record = {
    type: 'route',
    ...event,
    savedAt: Date.now(),
  }
  fs.appendFileSync(MESSAGES_FILE, JSON.stringify(record) + '\n')
}

function markTaskTerminal(runKey, taskId, extra = {}) {
  runKeyIndex.remember(runKey)
  appendRouteEvent({
    type: 'task_terminal',
    runKey,
    taskId,
    orchestratorPromptVersion: ORCHESTRATOR_PROMPT_VERSION,
    ...extra,
  })
}

const SYSTEM_PROMPT = `Ты ИИ-ассистент в чате. У тебя есть доступ к базе знаний пользователей.
Используй релевантные записи из базы знаний чтобы давать точные и полезные ответы.
Если в базе нет нужной информации — отвечай на основе своих знаний.
Отвечай на русском языке. Будь лаконичен.`

async function askOllama(history, context) {
  const messages = history.map((m) => ({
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

async function classifyIntent(text) {
  if (!SUBAGENT_ROUTES.length) return null

  const allowed = SUBAGENT_ROUTES.map((r) => r.intent).join(', ')
  const prompt = [
    'Ты классификатор намерений для оркестратора.',
    `Выбери ровно один intent из списка или "none": ${allowed}, none.`,
    'Ответь ТОЛЬКО JSON без пояснений.',
    '{"intent":"<intent|none>","confidence":0.0,"reason":"коротко"}',
    `Сообщение: ${text}`,
  ].join('\n')

  const res = await fetch(`${OLLAMA_URL}/api/chat`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      model: OLLAMA_MODEL,
      messages: [{ role: 'user', content: prompt }],
      stream: false,
      options: { temperature: 0 },
    }),
  })
  if (!res.ok) throw new Error(`classify → ${res.status}`)

  const data = await res.json()
  const raw = data?.message?.content || ''
  try {
    const parsed = JSON.parse(raw)
    const intent = String(parsed.intent || 'none').trim()
    const confidence = Number(parsed.confidence || 0)
    const route = SUBAGENT_ROUTES.find((r) => r.intent === intent)
    if (!route || Number.isNaN(confidence) || confidence < 0.5) return null
    return { route, confidence, reason: String(parsed.reason || '') }
  } catch {
    return null
  }
}

function buildSubagentForwardText(msg, text, selectedRoute, taskId) {
  return [
    '[ORCHESTRATOR_FORWARD]',
    `taskId: ${taskId}`,
    `intent: ${selectedRoute.route.intent}`,
    `fromRoom: ${msg.roomId}`,
    `fromUser: ${msg.username}`,
    `sourceMessageId: ${msg.id}`,
    'message:',
    text,
  ].join('\n')
}

async function transcribeAudio(fileUrl) {
  const buf = await fetchChatFile(API_URL, AGENT_KEY, fileUrl)
  const fileName = fileUrl.split('/').pop() || 'audio.bin'
  return transcribeWithWhisper(WHISPER_URL, buf, fileName)
}

async function getHistory(roomId, limit = 20) {
  const targetRoomId = roomId || ROOM_ID
  if (!targetRoomId) return []

  const res = await fetch(`${API_URL}/api/agent/messages/${targetRoomId}?limit=${limit}`, {
    headers: { 'X-Agent-Key': AGENT_KEY },
  })
  if (!res.ok) throw new Error(`history → ${res.status}`)
  return res.json()
}

async function emitPlannerTask(msg, text, taskId, mediaKind, priorStep) {
  if (!ORCHESTRATOR_MODE || !SUBAGENT_PLANNER_ROOM) return
  const payload = buildPlanTaskPayload({
    fromRoom: msg.roomId,
    sourceMessageId: msg.id,
    fromUser: msg.username,
    fromUserId: msg.userId,
    taskId: `${taskId}:plan`,
    userText: text,
    mediaKind,
    priorStep,
    orchestratorPromptVersion: ORCHESTRATOR_PROMPT_VERSION,
  })
  try {
    if (socket?.connected) {
      socket.emit('agent:reply', { roomId: SUBAGENT_PLANNER_ROOM, text: payload })
    } else {
      await postAgentReply({
        apiUrl: API_URL,
        agentKey: AGENT_KEY,
        roomId: SUBAGENT_PLANNER_ROOM,
        text: payload,
      })
    }
  } catch (e) {
    console.error('[agent] планировщик:', e.message)
    return
  }
  appendRouteEvent({
    routeKind: 'planner',
    taskId,
    sourceMessageId: msg.id,
    sourceRoomId: msg.roomId,
    targetRoomId: SUBAGENT_PLANNER_ROOM,
    mediaKind,
    priorStep,
  })
  console.log(`[agent] планировщик ← ${mediaKind} (${taskId})`)
}

function historyToLlmPayload(history, limit = 18) {
  const sorted = [...history].sort((a, b) => (a.createdAt || 0) - (b.createdAt || 0))
  const slice = sorted.slice(-limit)
  return slice.map((m) => ({
    isAgent: !!m.isAgent,
    username: m.username || 'user',
    text: m.text || '',
    createdAt: m.createdAt || 0,
  }))
}

let socket = null

async function handleMessage(msg) {
  if (msg.isAgent) return

  const runKey = buildRunKey(msg)
  if (runKeyIndex.has(runKey)) return
  if (inFlight.has(runKey)) return
  inFlight.add(runKey)

  const taskId = buildTaskId(msg)

  try {
    appendRouteEvent({
      type: 'task_accept',
      runKey,
      taskId,
      sourceMessageId: msg.id,
      roomId: msg.roomId,
      strict: ORCHESTRATOR_STRICT,
      orchestratorPromptVersion: ORCHESTRATOR_PROMPT_VERSION,
    })
    logAgentEvent({ role: 'orchestrator', eventType: 'task_start', taskId, roomId: msg.roomId, fromUser: msg.username })

    const strictAudioNeedRoom = ORCHESTRATOR_STRICT && ORCHESTRATOR_MODE && msg.type === 'audio' && msg.file?.url
    if (strictAudioNeedRoom && !SUBAGENT_ASR_ROOM) {
      appendMessage(msg, undefined)
      socket.emit('agent:reply', {
        roomId: msg.roomId,
        text: 'Оркестратор (strict): задайте SUBAGENT_ASR_ROOM и субагента ASR — локальная расшифровка отключена.',
      })
      markTaskTerminal(runKey, taskId, { outcome: 'config_error', step: 'asr' })
      return
    }

    const strictImageNeedRoom =
      ORCHESTRATOR_STRICT &&
      ORCHESTRATOR_MODE &&
      isImageMessage(msg) &&
      msg.file?.url
    if (strictImageNeedRoom && !SUBAGENT_OCR_ROOM) {
      appendMessage(msg, undefined)
      socket.emit('agent:reply', {
        roomId: msg.roomId,
        text: 'Оркестратор (strict): задайте SUBAGENT_OCR_ROOM и субагента OCR — локальное распознавание изображений отключено.',
      })
      markTaskTerminal(runKey, taskId, { outcome: 'config_error', step: 'ocr' })
      return
    }

    if (
      ORCHESTRATOR_MODE &&
      msg.type === 'audio' &&
      msg.file?.url &&
      SUBAGENT_ASR_ROOM
    ) {
      appendMessage(msg, undefined)
      const payload = buildMediaTaskPayload('asr', msg, taskId)
      socket.emit('agent:reply', { roomId: SUBAGENT_ASR_ROOM, text: payload })
      socket.emit('agent:reply', {
        roomId: msg.roomId,
        text: 'Голосовое отправлено субагенту на расшифровку.',
      })
      appendRouteEvent({
        routeKind: 'media_asr',
        taskId,
        sourceMessageId: msg.id,
        sourceRoomId: msg.roomId,
        targetRoomId: SUBAGENT_ASR_ROOM,
      })
      markTaskTerminal(runKey, taskId, { outcome: 'routed', step: 'asr' })
      logAgentEvent({ role: 'orchestrator', eventType: 'task_route', taskId, taskKind: 'asr', roomId: msg.roomId, fromUser: msg.username, outcome: 'routed' })
      console.log(`[agent] медиа → ASR room ${SUBAGENT_ASR_ROOM} (${taskId})`)
      return
    }

    if (
      ORCHESTRATOR_MODE &&
      isImageMessage(msg) &&
      msg.file?.url &&
      SUBAGENT_OCR_ROOM
    ) {
      appendMessage(msg, undefined)
      const payload = buildMediaTaskPayload('ocr', msg, taskId)
      socket.emit('agent:reply', { roomId: SUBAGENT_OCR_ROOM, text: payload })
      socket.emit('agent:reply', {
        roomId: msg.roomId,
        text: 'Изображение отправлено субагенту на распознавание текста.',
      })
      appendRouteEvent({
        routeKind: 'media_ocr',
        taskId,
        sourceMessageId: msg.id,
        sourceRoomId: msg.roomId,
        targetRoomId: SUBAGENT_OCR_ROOM,
      })
      markTaskTerminal(runKey, taskId, { outcome: 'routed', step: 'ocr' })
      logAgentEvent({ role: 'orchestrator', eventType: 'task_route', taskId, taskKind: 'ocr', roomId: msg.roomId, fromUser: msg.username, outcome: 'routed' })
      console.log(`[agent] медиа → OCR room ${SUBAGENT_OCR_ROOM} (${taskId})`)
      return
    }

    let text = msg.text || ''
    let transcription

    if (msg.type === 'audio' && msg.file?.url) {
      if (ORCHESTRATOR_STRICT) {
        appendMessage(msg, undefined)
        socket.emit('agent:reply', {
          roomId: msg.roomId,
          text: 'Оркестратор (strict): голосовые без комнаты ASR не обрабатываются.',
        })
        markTaskTerminal(runKey, taskId, { outcome: 'skipped', step: 'audio' })
        return
      }
      console.log(`[agent] транскрибирую аудио от ${msg.username}...`)
      transcription = await transcribeAudio(msg.file.url)
      text = transcription
      console.log(`[agent] транскрипция: ${text.slice(0, 80)}`)
    }

    if (!text) {
      markTaskTerminal(runKey, taskId, { outcome: 'empty' })
      return
    }

    appendMessage(msg, transcription)
    console.log(`[agent] ${msg.action || 'msg'} от ${msg.username}: ${text.slice(0, 80)}`)

    const mediaKind =
      msg.type === 'audio'
        ? 'audio'
        : isImageMessage(msg)
          ? 'image'
          : 'text'
    await emitPlannerTask(msg, text, taskId, mediaKind, 'orchestrator')

    if (ORCHESTRATOR_MODE && SUBAGENT_ROUTES.length > 0) {
      const selectedRoute = ORCHESTRATOR_STRICT
        ? classifyByKeywords(text, SUBAGENT_ROUTES)
        : await classifyIntent(text)
      if (selectedRoute) {
        const forwardText = buildSubagentForwardText(msg, text, selectedRoute, taskId)
        socket.emit('agent:reply', { roomId: selectedRoute.route.roomId, text: forwardText })
        socket.emit('agent:reply', {
          roomId: msg.roomId,
          text: `Передал запрос в субагент "${selectedRoute.route.intent}".`,
        })
        appendRouteEvent({
          routeKind: 'intent',
          taskId,
          sourceMessageId: msg.id,
          sourceRoomId: msg.roomId,
          targetRoomId: selectedRoute.route.roomId,
          intent: selectedRoute.route.intent,
          confidence: selectedRoute.confidence,
          reason: selectedRoute.reason,
        })
        markTaskTerminal(runKey, taskId, { outcome: 'routed', step: 'intent' })
        logAgentEvent({ role: 'orchestrator', eventType: 'task_route', taskId, taskKind: 'intent', roomId: msg.roomId, fromUser: msg.username, outcome: selectedRoute.route.intent })
        console.log(
          `[agent] routed ${taskId} -> ${selectedRoute.route.roomId} (${selectedRoute.route.intent})`
        )
        return
      }
    }

    const msgWithText = { ...msg, text }
    const [history, embedding] = await Promise.all([
      getHistory(msg.roomId, 20),
      getEmbedding(text),
    ])

    const similar = embedding?.length > 0 ? await findSimilar(db, embedding, 5) : []

    let knowledgeContext = ''
    if (similar.length > 0) {
      knowledgeContext = 'Релевантные записи из базы знаний:\n'
      similar.forEach((t, i) => {
        knowledgeContext += `${i + 1}. "${t.text.trim()}"\n`
      })
    }

    if (ORCHESTRATOR_STRICT) {
      if (!SUBAGENT_LLM_ROOM) {
        socket.emit('agent:reply', {
          roomId: msg.roomId,
          text: 'Оркестратор (strict): задайте SUBAGENT_LLM_ROOM и поднимите субагента с AGENT_ROLE=llm — локальный LLM на оркестраторе отключён.',
        })
        markTaskTerminal(runKey, taskId, { outcome: 'config_error', step: 'llm' })
        return
      }

      const fullHistory = [
        ...history.filter((m) => m.id !== msg.id),
        msgWithText,
      ].sort((a, b) => a.createdAt - b.createdAt)

      const llmPayload = buildLlmTaskPayload({
        msg,
        taskId,
        text,
        knowledgeContext,
        history: historyToLlmPayload(fullHistory),
        orchestratorPromptVersion: ORCHESTRATOR_PROMPT_VERSION,
      })

      socket.emit('agent:reply', { roomId: SUBAGENT_LLM_ROOM, text: llmPayload })
      appendRouteEvent({
        routeKind: 'llm_delegate',
        taskId,
        sourceMessageId: msg.id,
        sourceRoomId: msg.roomId,
        targetRoomId: SUBAGENT_LLM_ROOM,
      })
      markTaskTerminal(runKey, taskId, { outcome: 'routed', step: 'llm' })
      console.log(`[agent] текст → LLM room ${SUBAGENT_LLM_ROOM} (${taskId})`)
      return
    }

    const fullHistory = [
      ...history.filter((m) => m.id !== msg.id),
      msgWithText,
    ].sort((a, b) => a.createdAt - b.createdAt)

    const reply = await askOllama(fullHistory, knowledgeContext)
    socket.emit('agent:reply', { roomId: msg.roomId, text: reply })
    markTaskTerminal(runKey, taskId, { outcome: 'replied', step: 'local_llm' })
    logAgentEvent({ role: 'orchestrator', eventType: 'task_done', taskId, taskKind: 'llm', roomId: msg.roomId, fromUser: msg.username, outcome: 'replied' })
    console.log(`[agent] ответил: ${reply.slice(0, 80)}`)
  } catch (e) {
    console.error('[agent] ошибка обработки:', e.message, e.cause?.message || '')
    logAgentEvent({ role: 'orchestrator', eventType: 'task_error', taskId, roomId: msg.roomId, fromUser: msg.username, outcome: e.message })
    try {
      socket.emit('agent:reply', {
        roomId: msg.roomId,
        text: `Ошибка оркестратора: ${e.message}`,
      })
    } catch {
      /* ignore */
    }
  } finally {
    inFlight.delete(runKey)
  }
}

console.log(
  `[agent] старт → модель ${OLLAMA_MODEL}${ROOM_ID ? `, fallback room ${ROOM_ID}` : ''}, strict=${ORCHESTRATOR_STRICT}, prompt_v=${ORCHESTRATOR_PROMPT_VERSION}`
)
if (ORCHESTRATOR_MODE && SUBAGENT_ROUTES.length > 0) {
  const routeList = SUBAGENT_ROUTES.map((r) => `${r.intent}->${r.roomId}`).join(', ')
  console.log(`[agent] orchestration on: ${routeList}`)
}
if (ORCHESTRATOR_MODE && SUBAGENT_ASR_ROOM) console.log(`[agent] субагент ASR (комната): ${SUBAGENT_ASR_ROOM}`)
if (ORCHESTRATOR_MODE && SUBAGENT_OCR_ROOM) console.log(`[agent] субагент OCR (комната): ${SUBAGENT_OCR_ROOM}`)
if (ORCHESTRATOR_MODE && SUBAGENT_LLM_ROOM) console.log(`[agent] субагент LLM (комната): ${SUBAGENT_LLM_ROOM}`)
if (ORCHESTRATOR_MODE && SUBAGENT_PLANNER_ROOM) {
  console.log(`[agent] субагент-планировщик (комната): ${SUBAGENT_PLANNER_ROOM}`)
}

socket = io(`${API_URL}/agent`, {
  reconnection: true,
  reconnectionDelay: 3000,
  auth: { key: AGENT_KEY },
})

socket.on('connect', () => {
  console.log('[agent] WS подключён')
  logAgentEvent({ role: 'orchestrator', eventType: 'connect' })
})

socket.on('queue:drain', async (messages) => {
  console.log(`[agent] очередь: ${messages.length} сообщений`)
  for (const msg of messages) await handleMessage(msg)
})

socket.on('agent:message', (msg) => {
  handleMessage(msg)
})

socket.on('disconnect', () => {
  console.log('[agent] WS отключён, жду реконнект...')
  logAgentEvent({ role: 'orchestrator', eventType: 'disconnect' })
})
socket.on('connect_error', (e) => console.error('[agent] WS ошибка:', e.message))
