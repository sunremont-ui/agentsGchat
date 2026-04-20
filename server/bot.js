import { config } from 'dotenv'
config()
import { Bot } from 'grammy'
import { getEmbedding, findSimilar } from './services/embeddings.js'
import pg from 'pg'
import fs from 'fs'
import os from 'os'
import path from 'path'
import FormData from 'form-data'
import ffmpegInstaller from '@ffmpeg-installer/ffmpeg'
import ffmpeg from 'fluent-ffmpeg'

ffmpeg.setFfmpegPath(ffmpegInstaller.path)

const { Pool } = pg
const db = new Pool({ connectionString: process.env.DATABASE_URL })
const bot = new Bot(process.env.TELEGRAM_BOT_TOKEN)

// chatId → conversationId в БД
const conversations = new Map()

const SYSTEM_PROMPT = `Ты второй мозг пользователя. У тебя есть доступ к его мыслям и записям.
Анализируй связи между мыслями, замечай паттерны и противоречия.
Помни историю текущего разговора.
Отвечай на русском языке.`

async function askOllama(history, context) {
  const messages = history.map(m => ({
    role: m.role,
    content: m.content,
  }))

  if (context) {
    const last = messages[messages.length - 1]
    last.content = `${context}\n\nСообщение: ${last.content}`
  }

  const response = await fetch(`${process.env.OLLAMA_URL}/api/chat`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      model: process.env.OLLAMA_MODEL || 'llama3.2',
      messages: [{ role: 'system', content: SYSTEM_PROMPT }, ...messages],
      stream: false,
    }),
  })

  const data = await response.json()
  return data.message.content
}

async function transcribeVoice(telegramFileUrl) {
  const audioRes = await fetch(telegramFileUrl)
  const buffer = Buffer.from(await audioRes.arrayBuffer())

  const tmpOgg = path.join(os.tmpdir(), `voice_${Date.now()}.ogg`)
  const tmpMp3 = path.join(os.tmpdir(), `voice_${Date.now()}.mp3`)

  fs.writeFileSync(tmpOgg, buffer)

  await new Promise((resolve, reject) => {
    ffmpeg(tmpOgg)
      .toFormat('mp3')
      .on('end', resolve)
      .on('error', reject)
      .save(tmpMp3)
  })

  const mp3Buffer = fs.readFileSync(tmpMp3)
  fs.unlinkSync(tmpOgg)
  fs.unlinkSync(tmpMp3)

  const form = new FormData()
  form.append('audio_file', mp3Buffer, {
    filename: 'audio.mp3',
    contentType: 'audio/mpeg',
    knownLength: mp3Buffer.length,
  })

  const whisperUrl = new URL(`${process.env.WHISPER_URL}/asr`)
  whisperUrl.searchParams.set('language', 'ru')
  whisperUrl.searchParams.set('task', 'transcribe')
  whisperUrl.searchParams.set('output', 'json')

  const whisperData = await new Promise((resolve, reject) => {
    form.submit(whisperUrl.toString(), (err, res) => {
      if (err) return reject(err)
      let data = ''
      res.on('data', chunk => (data += chunk))
      res.on('end', () => {
        try {
          resolve(JSON.parse(data))
        } catch {
          resolve({ text: data.trim() })
        }
      })
    })
  })

  const text = whisperData.text
  return typeof text === 'string' ? text.trim() : null
}

async function saveThought(text) {
  const embedding = await getEmbedding(text)
  await db.query(
    `INSERT INTO thoughts (text, embedding, created_at) VALUES ($1, $2::vector, NOW())`,
    [text, `[${embedding.join(',')}]`]
  )
}

async function getOrCreateConversation(chatId) {
  if (!conversations.has(chatId)) {
    const r = await db.query(
      'INSERT INTO conversations (created_at) VALUES (NOW()) RETURNING id'
    )
    conversations.set(chatId, r.rows[0].id)
  }
  return conversations.get(chatId)
}

// ── Команды ───────────────────────────────────────────────────────────────────

bot.command('start', ctx => {
  ctx.reply(
    'Привет! Я твой второй мозг.\n\n' +
    'Что умею:\n' +
    '• Текст — сохраняю как мысль и отвечаю с учётом твоих записей\n' +
    '• Голос — транскрибирую и сохраняю\n' +
    '• Фото — распознаю текст и сохраняю\n' +
    '• /search <запрос> — поиск по мыслям\n' +
    '• /thoughts — последние 10 мыслей\n' +
    '• /clear — очистить историю диалога'
  )
})

bot.command('clear', ctx => {
  conversations.delete(ctx.chat.id)
  ctx.reply('История диалога очищена.')
})

bot.command('thoughts', async ctx => {
  const result = await db.query(
    'SELECT text, created_at FROM thoughts ORDER BY created_at DESC LIMIT 10'
  )
  if (result.rows.length === 0) {
    return ctx.reply('Мыслей пока нет.')
  }
  const list = result.rows
    .map((r, i) => `${i + 1}. [${new Date(r.created_at).toLocaleDateString('ru')}] ${r.text.trim()}`)
    .join('\n\n')
  await ctx.reply(list)
})

bot.command('search', async ctx => {
  const query = ctx.message.text.replace('/search', '').trim()
  if (!query) {
    return ctx.reply('Напиши что искать. Например:\n/search идеи про бизнес')
  }

  await ctx.replyWithChatAction('typing')

  const embedding = await getEmbedding(query)
  const similar = await findSimilar(db, embedding, 10)

  if (similar.length === 0) return ctx.reply('Ничего не найдено.')

  const list = similar
    .map((t, i) => {
      const date = new Date(t.created_at).toLocaleDateString('ru')
      const pct = Math.round(t.similarity * 100)
      return `${i + 1}. [${date}] ${t.text.trim()} (${pct}%)`
    })
    .join('\n\n')

  await ctx.reply(`Нашёл ${similar.length} похожих мыслей:\n\n${list}`)
})

// ── Голос ─────────────────────────────────────────────────────────────────────

bot.on('message:voice', async ctx => {
  await ctx.replyWithChatAction('typing')
  try {
    const file = await ctx.getFile()
    const url = `https://api.telegram.org/file/bot${process.env.TELEGRAM_BOT_TOKEN}/${file.file_path}`
    const text = await transcribeVoice(url)

    if (!text) return ctx.reply('Не удалось распознать речь.')

    await saveThought(text)
    await ctx.reply(`Записал мысль:\n\n"${text}"`)
  } catch (e) {
    console.error('[voice]', e)
    await ctx.reply('Ошибка при обработке голосового.')
  }
})

// ── Фото ──────────────────────────────────────────────────────────────────────

bot.on('message:photo', async ctx => {
  await ctx.replyWithChatAction('typing')
  try {
    const photo = ctx.message.photo[ctx.message.photo.length - 1]
    const file = await ctx.api.getFile(photo.file_id)
    const url = `https://api.telegram.org/file/bot${process.env.TELEGRAM_BOT_TOKEN}/${file.file_path}`

    const imageRes = await fetch(url)
    const buffer = Buffer.from(await imageRes.arrayBuffer())
    const tmpImg = path.join(os.tmpdir(), `photo_${Date.now()}.jpg`)
    fs.writeFileSync(tmpImg, buffer)

    const { createWorker } = await import('tesseract.js')
    const worker = await createWorker('rus+eng')
    const { data: { text } } = await worker.recognize(tmpImg)
    await worker.terminate()
    fs.unlinkSync(tmpImg)

    const cleanText = text.trim()
    if (!cleanText || cleanText.length < 3) {
      return ctx.reply('Не удалось распознать текст на фото.')
    }

    await saveThought(cleanText)
    await ctx.reply(`Распознал и сохранил:\n\n"${cleanText}"`)
  } catch (e) {
    console.error('[photo]', e)
    await ctx.reply('Ошибка при обработке фото.')
  }
})

// ── Текст — главный обработчик ────────────────────────────────────────────────

bot.on('message:text', async ctx => {
  const message = ctx.message.text
  const chatId = ctx.chat.id

  await ctx.replyWithChatAction('typing')

  try {
    const convId = await getOrCreateConversation(chatId)

    await db.query(
      'INSERT INTO messages (conversation_id, role, text) VALUES ($1, $2, $3)',
      [convId, 'user', message]
    )

    const [historyResult, embedding] = await Promise.all([
      db.query(
        'SELECT role, text FROM messages WHERE conversation_id = $1 ORDER BY created_at ASC',
        [convId]
      ),
      getEmbedding(message),
    ])

    const similar = await findSimilar(db, embedding, 5)

    let context = ''
    if (similar.length > 0) {
      context = 'Вот записанные мысли пользователя, связанные с темой:\n\n'
      similar.forEach((t, i) => {
        context += `${i + 1}. "${t.text.trim()}" (${new Date(t.created_at).toLocaleDateString('ru')})\n`
      })
    }

    const history = historyResult.rows.map(m => ({
      role: m.role,
      content: m.text,
    }))

    const reply = await askOllama(history, context)

    await db.query(
      'INSERT INTO messages (conversation_id, role, text) VALUES ($1, $2, $3)',
      [convId, 'assistant', reply]
    )

    await ctx.reply(reply)
  } catch (e) {
    console.error('[text]', e)
    await ctx.reply('Произошла ошибка. Попробуй ещё раз.')
  }
})

bot.start()
console.log(`[bot] Запущен, модель: ${process.env.OLLAMA_MODEL || 'llama3.2'}`)
