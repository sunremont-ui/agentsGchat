export const ORCH_TASK_PREFIX = '__ORCH_TASK__'

export function buildRunKey(msg) {
  return `${msg.roomId}:${msg.id}:${msg.action || 'new'}`
}

export function buildTaskId(msg) {
  const rid = String(msg.roomId ?? 'room').replace(/[^\w.-]+/g, '_')
  return `orch-${rid}-${msg.id}-${msg.createdAt || 0}`
}

export function buildMediaTaskPayload(kind, msg, taskId) {
  const task = {
    kind,
    taskId,
    fromRoom: msg.roomId,
    fromUser: msg.username,
    fromUserId: msg.userId,
    sourceMessageId: msg.id,
    fileUrl: msg.file.url,
    caption: msg.text?.trim() || undefined,
  }
  return `${ORCH_TASK_PREFIX}${JSON.stringify(task)}`
}

export function buildLlmTaskPayload({
  msg,
  taskId,
  text,
  knowledgeContext,
  history,
  orchestratorPromptVersion,
}) {
  const task = {
    kind: 'llm',
    taskId,
    orchestratorPromptVersion,
    fromRoom: msg.roomId,
    fromUser: msg.username,
    fromUserId: msg.userId,
    sourceMessageId: msg.id,
    text,
    knowledgeContext: knowledgeContext || '',
    history: history || [],
  }
  return `${ORCH_TASK_PREFIX}${JSON.stringify(task)}`
}

/** Задача субагенту-планировщику после текста / ASR / OCR. */
export function buildPlanTaskPayload({
  fromRoom,
  sourceMessageId,
  fromUser,
  fromUserId,
  taskId,
  userText,
  mediaKind,
  priorStep,
  orchestratorPromptVersion,
}) {
  const task = {
    kind: 'plan',
    taskId: taskId || `plan-${sourceMessageId}`,
    fromRoom,
    fromUser,
    fromUserId,
    sourceMessageId,
    userText: String(userText || '').trim(),
    mediaKind: mediaKind || 'text',
    priorStep: priorStep || 'orchestrator',
    orchestratorPromptVersion: orchestratorPromptVersion || '1',
  }
  return `${ORCH_TASK_PREFIX}${JSON.stringify(task)}`
}

export function parseOrchestratorTask(text) {
  if (!text || typeof text !== 'string') return null
  if (!text.startsWith(ORCH_TASK_PREFIX)) return null
  try {
    return JSON.parse(text.slice(ORCH_TASK_PREFIX.length).trim())
  } catch {
    return null
  }
}

export function isImageMessage(msg) {
  const t = String(msg.type || '').toLowerCase()
  if (['image', 'photo', 'picture', 'sticker'].includes(t)) return true
  const mime = String(msg.file?.mimetype || msg.mimeType || '').toLowerCase()
  if (mime.startsWith('image/')) return true
  return false
}

/** Без LLM на оркестраторе: совпадение по keywords / intent / словам из description. */
export function classifyByKeywords(text, routes) {
  if (!routes.length || !String(text || '').trim()) return null
  const t = text.toLowerCase()
  for (const r of routes) {
    const kws = []
    if (Array.isArray(r.keywords)) kws.push(...r.keywords.map(String))
    kws.push(r.intent.replace(/[_-]/g, ' '))
    if (r.description) {
      const words = r.description
        .toLowerCase()
        .split(/\s+/)
        .filter((w) => w.length > 3)
      kws.push(...words)
    }
    for (const kw of kws) {
      const k = String(kw).toLowerCase().trim()
      if (k.length >= 2 && t.includes(k)) {
        return { route: r, confidence: 0.85, reason: `keyword:${k}` }
      }
    }
  }
  return null
}
