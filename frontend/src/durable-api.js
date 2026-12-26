// Native EventSource cannot carry the bearer header. Fetch keeps credentials
// out of URLs, including when a connection resumes from its last event ID.
export function durableApi(base, token, onUnauthorized) {
  async function request(path, { signal, body, stream = false } = {}) {
    const headers = { Authorization: `Bearer ${token}` }
    if (body) headers['Content-Type'] = 'application/json'
    if (stream) headers.Accept = 'text/event-stream'
    const response = await fetch(base + path, {
      headers, signal, cache: 'no-store', redirect: 'error',
      method: body ? 'POST' : 'GET', body: body && JSON.stringify(body),
    })
    if (!response.ok) {
      if (response.status === 401 && !signal?.aborted) onUnauthorized()
      const error = await response.json().catch(() => ({}))
      throw Object.assign(new Error(error.error || `Request failed (${response.status})`), { status: response.status })
    }
    if (stream) return response.body
    if (response.status !== 204) return response.json()
  }

  async function follow(thread, signal, onEvent, onStatus) {
    let after = thread.cursor
    let delay = 500
    while (!signal.aborted) {
      try {
        const body = await request(`/threads/${thread.id}/stream?after=${after}`, { signal, stream: true })
        if (signal.aborted) return
        onStatus('connected')
        let pending = ''
        for await (const chunk of body.pipeThrough(new TextDecoderStream())) {
          if (signal.aborted) return
          pending += chunk
          // Axum serializes each JSON event as one data line. Ignore SSE IDs
          // and keep-alive comments; the payload carries the same cursor.
          const lines = pending.split('\n')
          pending = lines.pop()
          for (const line of lines) {
            if (!line.startsWith('data:')) continue
            const event = JSON.parse(line.slice(5))
            if (event.id <= after) continue
            onEvent(event)
            after = event.id
            delay = 500
          }
        }
      } catch (error) {
        if (signal.aborted || error.status === 401) return
        if (error.status === 404 || error.status === 403 || (!error.status && !(error instanceof TypeError))) throw error
      }
      if (signal.aborted) return
      onStatus('connecting')
      await new Promise(resolve => setTimeout(resolve, delay))
      delay = Math.min(delay * 2, 10000)
    }
  }

  return { request, follow }
}
