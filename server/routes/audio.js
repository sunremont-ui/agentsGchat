import fetch from 'node-fetch'
import FormData from 'form-data'
import { db } from '../index.js'
import { getEmbedding, findSimilar } from '../services/embeddings.js'

export default async function audioRoutes(app) {
  app.post('/audio', async (req, reply) => {
    const data = await req.file()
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

    const text_response = await whisperRes.text()
    console.log('Whisper response:', text_response)

    if (!text_response) {
      return { id: null, text: 'Whisper вернул пустой ответ', created_at: new Date() }
    }

    const { text } = JSON.parse(text_response)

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
  const embedding = await getEmbedding(query)
  const similar = await findSimilar(db, embedding)
  return similar
})
}