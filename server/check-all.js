import { config } from 'dotenv'
config()
import pg from 'pg'
const { Pool } = pg
const db = new Pool({ connectionString: process.env.DATABASE_URL })

console.log('\n=== ГОЛОСОВЫЕ МЫСЛИ ===')
const thoughts = await db.query(
  'SELECT id, text, created_at, embedding IS NOT NULL as has_embedding FROM thoughts ORDER BY created_at DESC'
)
thoughts.rows.forEach(t => {
  console.log(`[${t.id}] ${new Date(t.created_at).toLocaleString('ru')} | эмбеддинг: ${t.has_embedding}`)
  console.log(`     ${t.text.trim()}`)
})

console.log('\n=== РАЗГОВОРЫ ===')
const convs = await db.query(
  'SELECT id, created_at FROM conversations ORDER BY created_at DESC'
)
convs.rows.forEach(c => {
  console.log(`[${c.id}] ${new Date(c.created_at).toLocaleString('ru')}`)
})

console.log('\n=== СООБЩЕНИЯ ===')
const msgs = await db.query(
  'SELECT id, conversation_id, role, text, created_at FROM messages ORDER BY created_at DESC LIMIT 20'
)
msgs.rows.forEach(m => {
  console.log(`[conv:${m.conversation_id}] ${m.role.toUpperCase()}: ${m.text.trim().slice(0, 80)}`)
})

console.log(`\nВсего мыслей: ${thoughts.rows.length}`)
console.log(`Всего разговоров: ${convs.rows.length}`)
console.log(`Всего сообщений: ${msgs.rows.length} (показаны последние 20)`)

await db.end()