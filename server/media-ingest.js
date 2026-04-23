import fs from 'fs'
import os from 'os'
import path from 'path'

export async function fetchChatFile(apiBase, agentKey, filePathOrUrl) {
  const isAbs = /^https?:\/\//i.test(filePathOrUrl)
  const base = String(apiBase || '').replace(/\/$/, '')
  const url = isAbs ? filePathOrUrl : `${base}${filePathOrUrl.startsWith('/') ? '' : '/'}${filePathOrUrl}`
  const headers = isAbs ? {} : { 'X-Agent-Key': agentKey }
  const res = await fetch(url, { headers })
  if (!res.ok) throw new Error(`download file → ${res.status}`)
  return Buffer.from(await res.arrayBuffer())
}

export async function transcribeWithWhisper(whisperUrl, audioBuffer, fileName = 'audio.bin') {
  const form = new FormData()
  form.append('audio_file', new Blob([audioBuffer]), fileName)
  const url = `${whisperUrl.replace(/\/$/, '')}/asr?language=ru&task=transcribe&output=json`
  const res = await fetch(url, { method: 'POST', body: form })
  if (!res.ok) throw new Error(`whisper → ${res.status}`)
  const raw = (await res.text()).trim()
  if (!raw) return ''
  try {
    const { text } = JSON.parse(raw)
    return String(text || '').trim()
  } catch {
    return raw
  }
}

export async function ocrImageBuffer(buffer, langs = 'rus+eng') {
  const tmp = path.join(os.tmpdir(), `orch_ocr_${Date.now()}.img`)
  fs.writeFileSync(tmp, buffer)
  try {
    const { createWorker } = await import('tesseract.js')
    const worker = await createWorker(langs)
    const {
      data: { text },
    } = await worker.recognize(tmp)
    await worker.terminate()
    return String(text || '').trim()
  } finally {
    try {
      fs.unlinkSync(tmp)
    } catch {
      /* ignore */
    }
  }
}
