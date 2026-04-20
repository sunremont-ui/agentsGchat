import { config } from 'dotenv'
config()
import { Bot } from 'grammy'
import { getEmbedding, findSimilar } from './services/embeddings.js'
import Anthropic from '@anthropic-ai/sdk'
import pg from 'pg'

const { Pool } = pg
const db = new Pool({ connectionString: process.env.DATABASE_URL })
const bot = new Bot(process.env.TELEGRAM_BOT_TOKEN)
const client = new Anthropic({ apiKey: process.env.ANTHROPIC_API_KEY })

const conversations = new Map()

bot.command('start', (ctx) => {
  ctx.reply('Привет! Я твой второй мозг. Пиши мне свои мысли или задавай вопросы.')
})

bot.command('clear', (ctx) => {
  conversations.delete(ctx.chat.id)
  ctx.reply('История очищена.')
})

bot.on('message:text', async (ctx) => {
  const message = ctx.message.text
  const chatId = ctx.chat.id

  await ctx.replyWithChatAction('typing')

  try {
    if (!conversations.has(chatId)) {
      const r = await db.query(
        'INSERT INTO conversations (created_at) VALUES (NOW()) RETURNING id'
      )
      conversations.set(chatId, { id: r.rows[0].id })
    }

    const conv = conversations.get(chatId)

    await db.query(
      'INSERT INTO messages (conversation_id, role, text) VALUES ($1, $2, $3)',
      [conv.id, 'user', message]
    )

    const historyResult = await db.query(
      'SELECT role, text FROM messages WHERE conversation_id = $1 ORDER BY created_at ASC',
      [conv.id]
    )

    const embedding = await getEmbedding(message)
    const similar = await findSimilar(db, embedding, 10)

    let context = ''
    if (similar.length > 0) {
      context = `Вот записанные мысли пользователя связанные с темой:\n\n`
      similar.forEach((t, i) => {
        context += `${i + 1}. "${t.text.trim()}" (${new Date(t.created_at).toLocaleDateString('ru')})\n`
      })
      context += '\n'
    }

    const messages = [
      ...historyResult.rows.slice(0, -1).map((m) => ({
        role: m.role,
        content: m.text,
      })),
      {
        role: 'user',
        content: `${context}Сообщение: ${message}`,
      },
    ]

    const response = await client.messages.create({
      model: 'claude-sonnet-4-20250514',
      max_tokens: 1000,
      system: `Ты второй мозг пользователя. У тебя есть доступ к его мыслям и записям.
Анализируй связи между мыслями, замечай паттерны и противоречия.
Помни историю текущего разговора.
Отвечай на русском языке.`,
      messages,
    })

    const reply = response.content[0].text

    await db.query(
      'INSERT INTO messages (conversation_id, role, text) VALUES ($1, $2, $3)',
      [conv.id, 'assistant', reply]
    )

    await ctx.reply(reply)

  } catch (e) {
    console.error(e)
    await ctx.reply('Произошла ошибка. Попробуй ещё раз.')
  }
})

bot.start()
console.log('Telegram бот запущен')