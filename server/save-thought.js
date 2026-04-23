import { getEmbedding } from './services/embeddings.js'

/** Сохранить распознанный текст в базу «мыслей» (pgvector), как в боте / audio route. */
export async function saveThoughtToBrain(pool, text) {
  if (!pool || !String(text || '').trim()) return
  const t = text.trim()
  let embedding
  try {
    embedding = await getEmbedding(t)
  } catch (e) {
    console.warn('[save-thought] embedding:', e.message)
    return
  }
  if (!embedding?.length) return
  await pool.query(
    `INSERT INTO thoughts (text, embedding, created_at) VALUES ($1, $2::vector, NOW())`,
    [t, `[${embedding.join(',')}]`],
  )
}
