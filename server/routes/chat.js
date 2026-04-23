import { config } from 'dotenv'
config()
import Anthropic from '@anthropic-ai/sdk'
import { getEmbedding, findSimilar } from '../services/embeddings.js'
import { db } from '../db.js'
import { authMiddleware } from '../middleware/auth.js'

const client = new Anthropic({ apiKey: process.env.ANTHROPIC_API_KEY })

export default async function chatRoutes(app) {

  app.addHook('preHandler', authMiddleware)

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
    const messageText = typeof message === 'string' ? message.trim() : ''

    if (!messageText) {
      return reply.code(400).send({
        error: 'request_error',
        message: 'message is required',
        statusCode: 400,
      })
    }

    let convId = conversation_id
    if (!convId) {
      const r = await db.query(
        'INSERT INTO conversations (created_at) VALUES (NOW()) RETURNING id'
      )
      convId = r.rows[0].id
    }

    await db.query(
      'INSERT INTO messages (conversation_id, role, text) VALUES ($1, $2, $3)',
      [convId, 'user', messageText]
    )

    const historyResult = await db.query(
      'SELECT role, text FROM messages WHERE conversation_id = $1 ORDER BY created_at ASC',
      [convId]
    )
    const history = historyResult.rows

    const embedding = await getEmbedding(messageText)
    const similar = await findSimilar(db, embedding, 10)

    let context = ''
    if (similar.length > 0) {
      context = `Р’РѕС‚ Р·Р°РїРёСЃР°РЅРЅС‹Рµ РјС‹СЃР»Рё РїРѕР»СЊР·РѕРІР°С‚РµР»СЏ СЃРІСЏР·Р°РЅРЅС‹Рµ СЃ С‚РµРјРѕР№:\n\n`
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
        content: `${context}РЎРѕРѕР±С‰РµРЅРёРµ: ${messageText}`,
      },
    ]

    const response = await client.messages.create({
      model: 'claude-sonnet-4-6',
      max_tokens: 1000,
      system: `РўС‹ РІС‚РѕСЂРѕР№ РјРѕР·Рі РїРѕР»СЊР·РѕРІР°С‚РµР»СЏ. РЈ С‚РµР±СЏ РµСЃС‚СЊ РґРѕСЃС‚СѓРї Рє РµРіРѕ РјС‹СЃР»СЏРј Рё Р·Р°РїРёСЃСЏРј.
РђРЅР°Р»РёР·РёСЂСѓР№ СЃРІСЏР·Рё РјРµР¶РґСѓ РјС‹СЃР»СЏРјРё, Р·Р°РјРµС‡Р°Р№ РїР°С‚С‚РµСЂРЅС‹ Рё РїСЂРѕС‚РёРІРѕСЂРµС‡РёСЏ.
РџРѕРјРЅРё РёСЃС‚РѕСЂРёСЋ С‚РµРєСѓС‰РµРіРѕ СЂР°Р·РіРѕРІРѕСЂР°.
РћС‚РІРµС‡Р°Р№ РЅР° СЂСѓСЃСЃРєРѕРј СЏР·С‹РєРµ.`,
      messages,
    })

    const replyText = response.content?.[0]?.text ?? ''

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

