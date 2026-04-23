import fetch from 'node-fetch'
import FormData from 'form-data'
import { db } from '../db.js'
import { getEmbedding, findSimilar } from '../services/embeddings.js'
import { authMiddleware } from '../middleware/auth.js'

export default async function audioRoutes(app) {

  app.addHook('preHandler', authMiddleware)

  app.post('/audio', async (req, reply) => {
    const data = await req.file()
    if (!data) {
      return reply.code(400).send({
        error: 'request_error',
        message: 'audio file is required',
        statusCode: 400,
      })
    }

    if (!process.env.WHISPER_URL) {
      return reply.code(503).send({
        error: 'request_error',
        message: 'WHISPER_URL is not configured',
        statusCode: 503,
      })
    }

    const buffer = await data.toBuffer()

    const form = new FormData()
    form.append('audio_file', buffer, {
      filename: data.filename || 'recording.m4a',
      contentType: data.mimetype,
    })

    const whisperRes = await fetch(
      `${process.env.WHISPER_URL}/asr?language=ru&task=transcribe&output=json`,
      { method: 'POST', body: form }
    )

    const textResponse = await whisperRes.text()

    if (!whisperRes.ok) {
      return reply.code(502).send({
        error: 'request_error',
        message: `whisper request failed: ${whisperRes.status}`,
        statusCode: 502,
        details: textResponse.slice(0, 500),
      })
    }

    if (!textResponse) {
      return { id: null, text: 'Whisper returned an empty response', created_at: new Date() }
    }

    let parsed
    try {
      parsed = JSON.parse(textResponse)
    } catch {
      return reply.code(502).send({
        error: 'request_error',
        message: 'whisper returned non-JSON response',
        statusCode: 502,
      })
    }

    const text = typeof parsed?.text === 'string' ? parsed.text.trim() : ''
    if (!text) {
      return reply.code(422).send({
        error: 'request_error',
        message: 'whisper returned empty text',
        statusCode: 422,
      })
    }

    const result = await db.query(
      `INSERT INTO thoughts (text, audio_size, created_at)
       VALUES ($1, $2, NOW()) RETURNING id, created_at`,
      [text, buffer.length]
    )

    const embedding = await getEmbedding(text)
    await db.query(
      `UPDATE thoughts SET embedding = $1::vector WHERE id = $2`,
      [`[${embedding.join(',')}]`, result.rows[0].id]
    )

    return {
      id: result.rows[0].id,
      text,
      created_at: result.rows[0].created_at,
    }
  })

  app.get('/thoughts', async (req, reply) => {
    const result = await db.query(
      'SELECT id, text, created_at FROM thoughts ORDER BY created_at DESC LIMIT 50'
    )
    return result.rows
  })

  app.post('/search', async (req, reply) => {
    const { query } = req.body
    const queryText = typeof query === 'string' ? query.trim() : ''
    if (!queryText) {
      return reply.code(400).send({
        error: 'request_error',
        message: 'query is required',
        statusCode: 400,
      })
    }

    const embedding = await getEmbedding(queryText)
    const similar = await findSimilar(db, embedding)
    return similar
  })
}
