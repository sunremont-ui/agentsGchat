/**
 * Транспорт к Chat API для агентов: ответ в любую комнату без обязательного membership.
 * @see POST /api/agent/reply, GET /api/agent/queue/{roomId}
 */

function base(apiUrl) {
  return String(apiUrl || '').replace(/\/$/, '')
}

export async function postAgentReply({ apiUrl, agentKey, roomId, text }) {
  const res = await fetch(`${base(apiUrl)}/api/agent/reply`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Agent-Key': agentKey,
    },
    body: JSON.stringify({ roomId, text }),
  })
  if (!res.ok) {
    const err = await res.text().catch(() => '')
    throw new Error(`agent/reply → ${res.status} ${err.slice(0, 200)}`)
  }
  return res
}

export async function fetchAgentQueue({ apiUrl, agentKey, roomId }) {
  const res = await fetch(`${base(apiUrl)}/api/agent/queue/${encodeURIComponent(roomId)}`, {
    headers: { 'X-Agent-Key': agentKey },
  })
  if (!res.ok) {
    const err = await res.text().catch(() => '')
    throw new Error(`agent/queue → ${res.status} ${err.slice(0, 200)}`)
  }
  const data = await res.json()
  return Array.isArray(data) ? data : data?.messages ?? data?.items ?? []
}
