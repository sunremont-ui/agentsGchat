import fs from 'fs'

/**
 * Идемпотентность по runKey: в лог пишется task_terminal после успешной обработки;
 * при старте подхватываются ключи из хвоста файла.
 */
export function createRunKeyIndex(messagesFile, maxTailBytes = 900_000) {
  const terminalRunKeys = new Set()

  function scan() {
    if (!fs.existsSync(messagesFile)) return
    const st = fs.statSync(messagesFile)
    if (st.size === 0) return
    const readSize = Math.min(st.size, maxTailBytes)
    const buf = Buffer.alloc(readSize)
    const fd = fs.openSync(messagesFile, 'r')
    try {
      const start = Math.max(0, st.size - readSize)
      fs.readSync(fd, buf, 0, readSize, start)
      const chunk = buf.toString('utf8')
      for (const line of chunk.split('\n')) {
        if (!line.trim()) continue
        try {
          const o = JSON.parse(line)
          if (o.type === 'task_terminal' && o.runKey) terminalRunKeys.add(o.runKey)
        } catch {
          /* ignore */
        }
      }
    } finally {
      fs.closeSync(fd)
    }
  }

  scan()

  return {
    has(runKey) {
      return terminalRunKeys.has(runKey)
    },
    remember(runKey) {
      terminalRunKeys.add(runKey)
    },
  }
}
