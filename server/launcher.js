/**
 * Запускает агентов из agent_configs (role + agent_key).
 * Orchestrator → agent.js, остальные роли → subagent-worker.js.
 * Перезапускает процесс автоматически при падении.
 */
import { config } from 'dotenv'
config()
import pg from 'pg'
import { spawn } from 'child_process'
import { fileURLToPath } from 'url'
import path from 'path'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const { Client } = pg

const DB_URL = process.env.DATABASE_URL
const API_URL = process.env.AGENT_API_URL

if (!DB_URL) {
  console.error('[launcher] DATABASE_URL не задан')
  process.exit(1)
}

async function loadConfigs() {
  const client = new Client({ connectionString: DB_URL })
  await client.connect()
  const r = await client.query(
    `SELECT * FROM agent_configs WHERE enabled = true AND agent_key != '' ORDER BY created_at ASC`
  )
  await client.end()
  return r.rows
}

function buildEnv(row) {
  const cfg = row.config || {}

  const env = {
    ...process.env,
    AGENT_KEY: row.agent_key,
    AGENT_ROLE: row.role,
    AGENT_API_URL: API_URL || process.env.AGENT_API_URL,
    DATABASE_URL: DB_URL,
    MESSAGES_FILE: `/app/data/messages-${row.role}-${row.id}.jsonl`,
    OLLAMA_URL: cfg.OLLAMA_URL || process.env.OLLAMA_URL || 'http://localhost:11434',
    OLLAMA_MODEL: cfg.OLLAMA_MODEL || process.env.OLLAMA_MODEL || 'llama3.2',
    WHISPER_URL: cfg.WHISPER_URL || process.env.WHISPER_URL || 'http://localhost:9000',
    // Прокидываем все поля из config JSONB как env vars
    ...Object.fromEntries(Object.entries(cfg).map(([k, v]) => [k, String(v)])),
  }

  // Настройки по роли
  if (row.role === 'orchestrator') {
    env.AGENT_ROOM_ID = row.room_id || ''
  }

  if (row.role === 'asr') {
    env.ALLOW_DIRECT_MEDIA = '1'      // принимает аудио напрямую из комнаты
    env.AGENT_REPLY_VIA_HTTP = '1'    // отвечает через HTTP (надёжнее WS)
    if (row.room_id) env.SUBAGENT_INBOX_ROOM = row.room_id
  }

  if (row.role === 'ocr') {
    env.ALLOW_DIRECT_MEDIA = '1'      // принимает картинки напрямую из комнаты
    env.AGENT_REPLY_VIA_HTTP = '1'
    if (row.room_id) env.SUBAGENT_INBOX_ROOM = row.room_id
  }

  if (row.role === 'llm') {
    env.AGENT_REPLY_VIA_HTTP = '1'
    if (row.room_id) env.SUBAGENT_INBOX_ROOM = row.room_id
  }

  if (row.role === 'plan') {
    env.AGENT_REPLY_VIA_HTTP = '1'
    if (row.room_id) env.SUBAGENT_INBOX_ROOM = row.room_id
  }

  return env
}

function spawnAgent(row) {
  const script = row.role === 'orchestrator' ? 'agent.js' : 'subagent-worker.js'
  const label = `[${row.role}#${row.id}]`
  const env = buildEnv(row)

  console.log(`${label} запуск → ${script}`)

  const child = spawn('node', [path.join(__dirname, script)], {
    env,
    stdio: 'inherit',
  })

  child.on('exit', (code, signal) => {
    const reason = signal ? `signal ${signal}` : `code ${code}`
    console.log(`${label} остановился (${reason}), перезапуск через 5с...`)
    setTimeout(() => spawnAgent(row), 5000)
  })

  child.on('error', (e) => {
    console.error(`${label} ошибка процесса:`, e.message)
  })

  return child
}

const configs = await loadConfigs()

if (!configs.length) {
  console.log('[launcher] Нет активных агентов в БД — добавьте агентов в дашборде (http://localhost:3001)')
  console.log('[launcher] Ожидание новых конфигов... (перезапустите контейнер после добавления)')
  process.exit(0)
}

console.log(`[launcher] Найдено агентов: ${configs.length}`)
for (const row of configs) {
  spawnAgent(row)
}
