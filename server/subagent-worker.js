/**
 * Субагенты: ASR (голос→текст), OCR (картинка→текст), LLM (диалог), plan (планировщик).
 *
 * Голос/картинка: результат сохраняется в Postgres (thoughts + embedding), ответ в комнату
 * пользователя, затем задача `kind: plan` уходит планировщику (SUBAGENT_PLANNER_ROOM).
 *
 * Транспорт ответов: POST /api/agent/reply (см. agent-transport.js), fallback WS.
 */
import { config } from 'dotenv'
config()
import { io } from 'socket.io-client'
import fs from 'fs'
import path from 'path'
import pg from 'pg'
import {
  parseOrchestratorTask,
  isImageMessage,
  buildPlanTaskPayload,
} from './orchestrator-tasks.js'
import { fetchChatFile, transcribeWithWhisper, ocrImageBuffer } from './media-ingest.js'
import { postAgentReply, fetchAgentQueue } from './agent-transport.js'
import { saveThoughtToBrain } from './save-thought.js'
import { logAgentEvent } from './db-events.js'

const MESSAGES_FILE = process.env.MESSAGES_FILE || '/app/data/messages-subagent.jsonl'
fs.mkdirSync(path.dirname(MESSAGES_FILE), { recursive: true })

const AGENT_KEY = process.env.AGENT_KEY
const API_URL = process.env.AGENT_API_URL
const AGENT_ROLE = String(process.env.AGENT_ROLE || '').toLowerCase()
const WHISPER_URL = process.env.WHISPER_URL || 'http://localhost:9000'
const OLLAMA_URL = process.env.OLLAMA_URL || 'http://localhost:11434'
const OLLAMA_MODEL = process.env.OLLAMA_MODEL || 'llama3.2'
const DIALOGUE_TWO_STEP = process.env.DIALOGUE_TWO_STEP === '1'
const ALLOW_DIRECT_MEDIA = process.env.ALLOW_DIRECT_MEDIA !== '0'
const OCR_LANGS = process.env.OCR_LANGS || 'rus+eng'
const PREFER_HTTP_REPLY = process.env.AGENT_REPLY_VIA_HTTP !== '0'
const SUBAGENT_DISABLE_WS = process.env.SUBAGENT_DISABLE_WS === '1'
const SUBAGENT_INBOX_ROOM = process.env.SUBAGENT_INBOX_ROOM?.trim() || ''
const SUBAGENT_POLL_MS = Math.max(1500, Number(process.env.SUBAGENT_POLL_MS) || 3000)
const SUBAGENT_PLANNER_ROOM = process.env.SUBAGENT_PLANNER_ROOM?.trim() || ''
const MEDIA_SAVE_TO_DB = process.env.MEDIA_SAVE_TO_DB !== '0'
const PLANNER_REPLY_TO_USER = process.env.PLANNER_REPLY_TO_USER !== '0'

const { Pool } = pg
const dbPool = process.env.DATABASE_URL ? new Pool({ connectionString: process.env.DATABASE_URL }) : null

if (!AGENT_KEY || !API_URL) {
  console.error('[subagent] Нужны AGENT_KEY и AGENT_API_URL')
  process.exit(1)
}

if (!['asr', 'ocr', 'llm', 'plan'].includes(AGENT_ROLE)) {
  console.error('[subagent] AGENT_ROLE должен быть asr, ocr, llm или plan')
  process.exit(1)
}

if (SUBAGENT_DISABLE_WS && !SUBAGENT_INBOX_ROOM) {
  console.error('[subagent] SUBAGENT_DISABLE_WS=1 требует SUBAGENT_INBOX_ROOM')
  process.exit(1)
}

if ((AGENT_ROLE === 'asr' || AGENT_ROLE === 'ocr') && MEDIA_SAVE_TO_DB && !dbPool) {
  console.warn('[subagent] MEDIA_SAVE_TO_DB без DATABASE_URL — сохранение в БД отключено')
}

const SYSTEM_PROMPT = `Ты ИИ-ассистент в чате. У тебя есть доступ к базе знаний пользователей.
Используй релевантные записи из базы знаний чтобы давать точные и полезные ответы.
Если в базе нет нужной информации — отвечай на основе своих знаний.
Отвечай на русском языке. Будь лаконичен.`

function appendLog(record) {
  fs.appendFileSync(MESSAGES_FILE, JSON.stringify({ ...record, savedAt: Date.now() }) + '\n')
}

const processing = new Set()

function validateMediaTask(task, role) {
  if (!task || typeof task !== 'object') return 'пустая задача'
  if (task.kind !== role) return `ожидался kind=${role}`
  if (!task.fileUrl || typeof task.fileUrl !== 'string') return 'нет fileUrl'
  if (!task.fromRoom || typeof task.fromRoom !== 'string') return 'нет fromRoom'
  return null
}

function validatePlanTask(task) {
  if (!task || task.kind !== 'plan') return 'не plan'
  if (!task.fromRoom) return 'нет fromRoom'
  if (!String(task.userText || '').trim()) return 'нет userText'
  return null
}

function directMediaTaskFromMessage(msg, role) {
  if (msg.isAgent) return null
  if (!msg.file?.url) return null
  const roomId = msg.roomId
  if (!roomId) return null

  const base = {
    taskId: `direct-${roomId}-${msg.id}-${msg.createdAt || 0}`,
    fromRoom: roomId,
    fromUser: msg.username,
    fromUserId: msg.userId,
    sourceMessageId: msg.id,
    fileUrl: msg.file.url,
    caption: msg.text?.trim() || undefined,
    _source: 'direct_room',
  }

  if (role === 'asr') {
    if (msg.type !== 'audio') return null
    return { kind: 'asr', ...base }
  }

  if (role === 'ocr') {
    if (!isImageMessage(msg)) return null
    return { kind: 'ocr', ...base }
  }

  return null
}

let socket = null

async function deliverReply(roomId, text) {
  if (!roomId) throw new Error('deliverReply: нет roomId')
  if (PREFER_HTTP_REPLY) {
    try {
      await postAgentReply({ apiUrl: API_URL, agentKey: AGENT_KEY, roomId, text })
      return
    } catch (e) {
      console.warn(`[subagent-${AGENT_ROLE}] HTTP reply, пробую WS:`, e.message)
    }
  }
  if (socket?.connected) {
    socket.emit('agent:reply', { roomId, text })
    return
  }
  await postAgentReply({ apiUrl: API_URL, agentKey: AGENT_KEY, roomId, text })
}

async function forwardPlanToPlanner(meta) {
  if (!SUBAGENT_PLANNER_ROOM) return
  const planPayload = buildPlanTaskPayload({
    fromRoom: meta.fromRoom,
    sourceMessageId: meta.sourceMessageId,
    fromUser: meta.fromUser,
    fromUserId: meta.fromUserId,
    taskId: meta.planTaskId,
    userText: meta.userText,
    mediaKind: meta.mediaKind,
    priorStep: meta.priorStep,
    orchestratorPromptVersion: meta.orchestratorPromptVersion || '1',
  })
  try {
    await postAgentReply({
      apiUrl: API_URL,
      agentKey: AGENT_KEY,
      roomId: SUBAGENT_PLANNER_ROOM,
      text: planPayload,
    })
    appendLog({
      type: 'planner_forward',
      role: AGENT_ROLE,
      targetRoom: SUBAGENT_PLANNER_ROOM,
      planTaskId: meta.planTaskId,
      mediaKind: meta.mediaKind,
    })
    console.log(`[subagent-${AGENT_ROLE}] → планировщик ${SUBAGENT_PLANNER_ROOM}`)
  } catch (e) {
    console.error(`[subagent-${AGENT_ROLE}] не удалось передать планировщику:`, e.message)
  }
}

async function askOllamaMessages(messages) {
  const res = await fetch(`${OLLAMA_URL}/api/chat`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      model: OLLAMA_MODEL,
      messages,
      stream: false,
    }),
  })
  if (!res.ok) throw new Error(`ollama → ${res.status}`)
  const data = await res.json()
  return data.message.content
}

async function handlePlanTask(task) {
  const idKey = `${task.taskId}:plan`
  if (processing.has(idKey)) return
  processing.add(idKey)

  try {
    const prompt = [
      'Ты планировщик. По запросу пользователя составь краткий план (маркированный список, 3–7 пунктов).',
      `Тип входа: ${task.mediaKind}. Этап: ${task.priorStep}.`,
      `Сообщение пользователя:\n${task.userText}`,
    ].join('\n')

    const plan = await askOllamaMessages([{ role: 'user', content: prompt }])

    appendLog({
      type: 'plan_result',
      taskId: task.taskId,
      fromRoom: task.fromRoom,
      preview: String(plan).slice(0, 300),
    })

    if (PLANNER_REPLY_TO_USER) {
      await deliverReply(task.fromRoom, `План:\n${plan}`)
    }
    console.log(`[subagent-plan] готово для ${task.fromRoom}`)
  } catch (e) {
    console.error('[subagent-plan] ошибка:', e.message)
    if (PLANNER_REPLY_TO_USER) {
      try {
        await deliverReply(task.fromRoom, `Не удалось построить план: ${e.message}`)
      } catch {
        /* ignore */
      }
    }
  } finally {
    setTimeout(() => processing.delete(idKey), 60_000)
  }
}

async function handleLlmTask(task) {
  const idKey = `${task.taskId || task.sourceMessageId}:llm`
  if (processing.has(idKey)) return
  processing.add(idKey)

  try {
    const history = Array.isArray(task.history) ? task.history : []
    const mapped = history.map((m) => ({
      role: m.isAgent ? 'assistant' : 'user',
      content: m.isAgent ? m.text : `${m.username}: ${m.text}`,
    }))

    let ctx = String(task.knowledgeContext || '').trim()
    if (ctx) ctx = `${ctx}\n\n`

    if (mapped.length > 0 && mapped[mapped.length - 1].role === 'user') {
      mapped[mapped.length - 1].content = `${ctx}${mapped[mapped.length - 1].content}`
    } else {
      mapped.push({ role: 'user', content: `${ctx}Сообщение: ${task.text}` })
    }

    const ollamaMessages = [{ role: 'system', content: SYSTEM_PROMPT }, ...mapped]

    let reply = await askOllamaMessages(ollamaMessages)

    if (DIALOGUE_TWO_STEP) {
      reply = await askOllamaMessages([
        {
          role: 'user',
          content: `Ты редактор. Сожми и отполируй ответ для пользователя, без служебных меток и преамбул. Черновик:\n\n${reply}`,
        },
      ])
    }

    appendLog({
      type: 'llm_result',
      role: 'llm',
      taskId: task.taskId,
      sourceMessageId: task.sourceMessageId,
      fromRoom: task.fromRoom,
      replyPreview: String(reply).slice(0, 200),
    })

    await deliverReply(task.fromRoom, reply)
    logAgentEvent({ role: 'llm', eventType: 'task_done', taskId: task.taskId, taskKind: 'llm', roomId: task.fromRoom, fromUser: task.fromUser, outcome: 'replied' })
    console.log(`[subagent-llm] → ${task.fromRoom}: ${String(reply).slice(0, 80)}`)
  } catch (e) {
    console.error('[subagent-llm] ошибка:', e.message)
    try {
      await deliverReply(task.fromRoom, `Ошибка диалогового агента: ${e.message}`)
    } catch (e2) {
      console.error('[subagent-llm] не удалось доставить ошибку:', e2.message)
    }
  } finally {
    setTimeout(() => processing.delete(idKey), 60_000)
  }
}

async function handleMediaTask(task) {
  const err = validateMediaTask(task, AGENT_ROLE)
  if (err) {
    console.warn(`[subagent-${AGENT_ROLE}] пропуск задачи: ${err}`, task)
    return
  }

  const idKey = `${task.taskId || task.sourceMessageId}:${task.kind}`
  if (processing.has(idKey)) return
  processing.add(idKey)

  const replyRoom = task.fromRoom
  const priorStep = AGENT_ROLE

  try {
    appendLog({
      type: 'media_request',
      role: AGENT_ROLE,
      taskId: task.taskId,
      sourceMessageId: task.sourceMessageId,
      fromRoom: replyRoom,
      fileUrl: task.fileUrl,
      source: task._source || 'orchestrator',
    })
    logAgentEvent({ role: AGENT_ROLE, eventType: 'task_start', taskId: task.taskId, taskKind: task.kind, roomId: replyRoom, fromUser: task.fromUser })

    const buf = await fetchChatFile(API_URL, AGENT_KEY, task.fileUrl)

    let text
    if (task.kind === 'asr') {
      const fileName = String(task.fileUrl).split('/').pop() || 'audio.bin'
      text = await transcribeWithWhisper(WHISPER_URL, buf, fileName)
    } else {
      text = await ocrImageBuffer(buf, OCR_LANGS)
    }

    if (!text) {
      text = task.kind === 'asr' ? '(пустая транскрипция)' : '(текст на изображении не распознан)'
    }

    let reply = text
    if (task.caption) reply = `${text}\n\n(подпись: ${task.caption})`

    if (dbPool && MEDIA_SAVE_TO_DB && text && !text.startsWith('(')) {
      try {
        await saveThoughtToBrain(dbPool, text)
        appendLog({ type: 'thought_saved', role: AGENT_ROLE, sourceMessageId: task.sourceMessageId })
      } catch (e) {
        console.error(`[subagent-${AGENT_ROLE}] сохранение в БД:`, e.message)
      }
    }

    appendLog({
      type: 'media_result',
      role: AGENT_ROLE,
      taskId: task.taskId,
      sourceMessageId: task.sourceMessageId,
      fromRoom: replyRoom,
      text,
    })

    await deliverReply(replyRoom, reply)
    logAgentEvent({ role: AGENT_ROLE, eventType: 'task_done', taskId: task.taskId, taskKind: task.kind, roomId: replyRoom, fromUser: task.fromUser, outcome: 'delivered' })
    console.log(`[subagent-${AGENT_ROLE}] → ${replyRoom}: ${text.slice(0, 80)}`)

    await forwardPlanToPlanner({
      fromRoom: task.fromRoom,
      sourceMessageId: task.sourceMessageId,
      fromUser: task.fromUser,
      fromUserId: task.fromUserId,
      planTaskId: `${task.taskId || task.sourceMessageId}:after_${priorStep}`,
      userText: text,
      mediaKind: task.kind === 'asr' ? 'audio' : 'image',
      priorStep,
    })
  } catch (e) {
    console.error(`[subagent-${AGENT_ROLE}] ошибка:`, e.message)
    try {
      await deliverReply(
        replyRoom,
        `Ошибка ${AGENT_ROLE === 'asr' ? 'расшифровки' : 'OCR'}: ${e.message}`
      )
    } catch (e2) {
      console.error(`[subagent-${AGENT_ROLE}] не удалось доставить ошибку:`, e2.message)
    }
  } finally {
    setTimeout(() => processing.delete(idKey), 60_000)
  }
}

function resolveMediaTask(msg) {
  const parsed = parseOrchestratorTask(msg.text)
  if (parsed && parsed.kind === AGENT_ROLE && parsed.fromRoom && parsed.fileUrl) {
    return parsed
  }
  if (ALLOW_DIRECT_MEDIA && (AGENT_ROLE === 'asr' || AGENT_ROLE === 'ocr')) {
    return directMediaTaskFromMessage(msg, AGENT_ROLE)
  }
  return null
}

function handleMessage(msg) {
  if (msg.isAgent) return   // игнорируем сообщения от других агентов

  if (AGENT_ROLE === 'asr') {
    // Принимает: аудио-сообщения (прямые или задачи от оркестратора)
    const task = resolveMediaTask(msg)
    if (!task) return
    void handleMediaTask(task)
    return
  }

  if (AGENT_ROLE === 'ocr') {
    // Принимает: изображения (прямые или задачи от оркестратора)
    const task = resolveMediaTask(msg)
    if (!task) return
    void handleMediaTask(task)
    return
  }

  if (AGENT_ROLE === 'llm') {
    // Принимает: текстовые задачи от оркестратора
    const task = parseOrchestratorTask(msg.text)
    if (task?.kind === 'llm') void handleLlmTask(task)
    return
  }

  if (AGENT_ROLE === 'plan') {
    // Принимает: задачи планирования от оркестратора
    const task = parseOrchestratorTask(msg.text)
    const verr = validatePlanTask(task)
    if (verr) return
    void handlePlanTask(task)
    return
  }
}

const ROLE_DESC = {
  asr:  'голос → текст (Whisper)',
  ocr:  'картинка → текст (Tesseract)',
  llm:  'диалог (Ollama)',
  plan: 'планировщик (Ollama)',
}
console.log(
  `[subagent-${AGENT_ROLE}] старт: ${ROLE_DESC[AGENT_ROLE] || AGENT_ROLE}` +
  ` | ${API_URL} | http_reply=${PREFER_HTTP_REPLY} ws=${!SUBAGENT_DISABLE_WS}` +
  (SUBAGENT_INBOX_ROOM ? ` | inbox=${SUBAGENT_INBOX_ROOM}` : '') +
  (SUBAGENT_PLANNER_ROOM ? ` | planner=${SUBAGENT_PLANNER_ROOM}` : '')
)

if (!SUBAGENT_DISABLE_WS) {
  socket = io(`${API_URL}/agent`, {
    reconnection: true,
    reconnectionDelay: 3000,
    auth: { key: AGENT_KEY },
  })

  socket.on('connect', () => {
    console.log(`[subagent-${AGENT_ROLE}] WS подключён`)
    logAgentEvent({ role: AGENT_ROLE, eventType: 'connect' })
  })

  socket.on('queue:drain', async (messages) => {
    for (const msg of messages) handleMessage(msg)
  })

  socket.on('agent:message', (msg) => {
    handleMessage(msg)
  })

  socket.on('disconnect', () => console.log(`[subagent-${AGENT_ROLE}] WS отключён`))
  socket.on('connect_error', (e) => console.error(`[subagent-${AGENT_ROLE}] WS ошибка:`, e.message))
}

if (SUBAGENT_DISABLE_WS && SUBAGENT_INBOX_ROOM) {
  const tick = async () => {
    try {
      const list = await fetchAgentQueue({
        apiUrl: API_URL,
        agentKey: AGENT_KEY,
        roomId: SUBAGENT_INBOX_ROOM,
      })
      for (const msg of list) handleMessage(msg)
    } catch (e) {
      console.error(`[subagent-${AGENT_ROLE}] queue:`, e.message)
    }
  }
  void tick()
  setInterval(tick, SUBAGENT_POLL_MS)
}
