const OLLAMA_URL = process.env.OLLAMA_URL || 'http://localhost:11434'

export async function getEmbedding(text) {
  const response = await fetch(`${OLLAMA_URL}/api/embeddings`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ model: 'nomic-embed-text', prompt: text }),
  })
  if (!response.ok) throw new Error(`Ollama embeddings error: ${response.status}`)
  const data = await response.json()
  return data.embedding
}

export async function findSimilar(db, embedding, limit = 10) {
  const result = await db.query(
    `SELECT id, text, created_at,
     1 - (embedding <=> $1::vector) as similarity
     FROM thoughts
     WHERE embedding IS NOT NULL
     ORDER BY embedding <=> $1::vector
     LIMIT $2`,
    [`[${embedding.join(',')}]`, limit]
  )
  return result.rows
}
