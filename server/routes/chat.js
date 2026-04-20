import { config } from 'dotenv'
config()
import Anthropic from '@anthropic-ai/sdk'
import { getEmbedding, findSimilar } from '../services/embeddings.js'
import { db } from '../index.js'

const client = new Anthropic({ apiKey: process.env.ANTHROPIC_API_KEY })

export default async function chatRoutes(app) {

  app.post('/conversation', async (req, reply) => {
    const result = await db.query(
      'INSERT INTO conversations (created_at) VALUES (NOW()) RETURNING id'
    )
    return { conversation_id: result.rows[0].id }
  })

  app.get('/conversation/:id/messages', async (req, reply) => {
    const result = await db.query(
      'SELECT role, text, created_at FROM messages WHERE conversation_id = $1 ORDER BY created_at ASC',
      [req.params.id]
    )
    return result.rows
  })

  app.post('/chat', async (req, reply) => {
    const { message, conversation_id } = req.body

    let convId = conversation_id
    if (!convId) {
      const r = await db.query(
        'INSERT INTO conversations (created_at) VALUES (NOW()) RETURNING id'
      )
      convId = r.rows[0].id
    }

    await db.query(
      'INSERT INTO messages (conversation_id, role, text) VALUES ($1, $2, $3)',
      [convId, 'user', message]
    )

    const historyResult = await db.query(
      'SELECT role, text FROM messages WHERE conversation_id = $1 ORDER BY created_at ASC',
      [convId]
    )
    const history = historyResult.rows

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
      ...history.slice(0, -1).map((m) => ({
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

    const replyText = response.content[0].text

    await db.query(
      'INSERT INTO messages (conversation_id, role, text) VALUES ($1, $2, $3)',
      [convId, 'assistant', replyText]
    )

    return {
      reply: replyText,
      conversation_id: convId,
      context_used: similar.length,
    }
  })
}