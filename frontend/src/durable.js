import { durableApi } from './durable-api.js'

const $ = id => document.getElementById(id)
const statusLabel = {
  queued: 'Queued', running: 'Running', parked: 'Needs approval', sleeping: 'Sleeping',
  reconcile: 'Needs review', failed: 'Failed', done: 'Completed', steered: 'Steered',
}
const activeStates = ['running', 'parked', 'sleeping', 'reconcile']

function operationId() {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), n => n.toString(16).padStart(2, '0')).join('')
}

function element(tag, text, className) {
  const el = document.createElement(tag)
  el.textContent = text
  if (className) el.className = className
  return el
}

export function startDurable(base, ui) {
  const { dom, appendMessage, appendToolEvent, appendSystemMsg, renderAnswer, scrollToBottom } = ui
  const login = $('login')
  const tokenKey = `agentx:${base}:token`
  let api, actor, session, view, thread, decision, partial, retry, refreshTimer
  let indexRequest = 0
  let sending = false
  const admin = () => actor.role === 'admin'
  const setStatus = status => {
    ui.setStatus(status)
    // Admission is a separate HTTP request, independent of the event reader.
    if (thread && status === 'connecting') dom.btnSend.disabled = false
    if (sending) dom.btnSend.disabled = true
  }
  function notice(message = '') {
    $('notice').textContent = message
    $('notice').hidden = !message
  }

  function signOut(reason = '') {
    session?.abort()
    resetView()
    clearInterval(refreshTimer)
    sessionStorage.removeItem(tokenKey)
    api = actor = null
    dom.sessionList.replaceChildren()
    dom.sessionLabel.textContent = $('identity').textContent = ''
    dom.btnNewSession.disabled = true
    $('thread-heading').hidden = $('account').hidden = true
    $('login-error').textContent = reason
    $('token').value = ''
    setStatus('disconnected')
    if (!login.open) login.showModal()
    $('token').focus()
  }

  async function connect(token, remember) {
    const button = $('login-form').querySelector('button')
    button.disabled = true
    $('login-error').textContent = ''
    session = new AbortController()
    api = durableApi(base, token, () => signOut('Access token rejected. Connect again.'))
    try {
      const { actor: identity, threads } = await api.request('/threads', { signal: session.signal })
      actor = identity
      if (remember) sessionStorage.setItem(tokenKey, token)
      $('token').value = ''
      login.close()
      $('identity').textContent = `${actor.user} · ${actor.tenant} · ${actor.role}`
      $('thread-heading').hidden = $('account').hidden = false
      $('schedule-editor').hidden = !admin()
      dom.btnNewSession.disabled = false
      renderIndex(threads)
      const last = sessionStorage.getItem(`agentx:${base}:${actor.tenant}:${actor.user}:thread`)
      openThread(threads.find(t => t.id === last)?.id ?? threads[0]?.id)
      refreshTimer = setInterval(() => { if (!document.hidden) refreshIndex() }, 15000)
    } catch (error) {
      if (!session.signal.aborted) signOut(error.message)
    } finally {
      button.disabled = false
    }
  }

  function renderIndex(threads) {
    const items = threads.map(item => {
      const li = document.createElement('li')
      li.classList.toggle('active', item.id === thread?.id)
      li.dataset.id = item.id
      const button = element('button', '', 'thread-link')
      const label = element('span', item.goal, 'session-item-label')
      const scope = [item.parentId && 'Coding', item.private && 'Private', statusLabel[item.status],
        `${item.runCount} run${item.runCount === 1 ? '' : 's'}`].filter(Boolean)
      button.append(label, element('span', scope.join(' · '), 'session-item-meta'))
      button.dataset.state = item.status
      button.onclick = () => openThread(item.id)
      li.append(button)
      return li
    })
    dom.sessionList.replaceChildren(...items)
  }

  async function refreshIndex() {
    if (!actor) return
    const request = ++indexRequest
    const { signal } = session
    try {
      const result = await api.request('/threads', { signal })
      if (!signal.aborted && request === indexRequest) renderIndex(result.threads)
    } catch (error) {
      if (!signal.aborted) notice(`Could not refresh threads. ${error.message}`)
    }
  }

  function toggleDetails(show) {
    $('details').hidden = !show
    $('details-button').setAttribute('aria-expanded', String(show))
    if (show) loadSchedules()
  }

  function resetView() {
    view?.abort()
    view = new AbortController()
    thread = decision = partial = retry = null
    $('scope-note').textContent = ''
    sending = false
    notice()
    toggleDetails(false)
    $('details-button').hidden = $('new-thread').hidden = $('run-bar').hidden = true
    $('decision').hidden = dom.typingIndicator.hidden = true
    $('urgent').checked = false
    $('goal').value = $('observed').value = dom.messageInput.value = ''
    $('workspace-mode').value = 'read_only'
    $('visibility').value = 'shared'
    $('schedule-form').reset()
    $('feedback-form').reset()
    $('schedule-editor').open = false
    for (const id of ['schedules', 'runs', 'decision-call', 'current-goal', 'current-scope',
      'thread-id', 'schedule-status', 'feedback-status', 'run-status']) $(id).replaceChildren()
    dom.messages.replaceChildren()
    dom.messageInput.style.height = 'auto'
    dom.messageInput.readOnly = false
    $('sidebar').classList.remove('show')
    $('show-threads').setAttribute('aria-expanded', 'false')
  }

  async function openThread(id) {
    resetView()
    const { signal } = view
    for (const li of dom.sessionList.children) li.classList.toggle('active', li.dataset.id === id)
    dom.sessionLabel.textContent = id ? 'Loading thread…' : 'New thread'
    if (!id) {
      $('new-thread').hidden = false
      $('scope-note').textContent = admin() ? 'Workspace access and visibility are fixed after the first message.'
        : 'Private threads are visible only to you. An administrator cannot review actions in your private threads.'
      setStatus('connected')
      dom.messageInput.focus()
      return
    }
    setStatus('connecting')
    try {
      const snapshot = await api.request(`/threads/${id}`, { signal })
      if (signal.aborted) return
      thread = snapshot
      sessionStorage.setItem(`agentx:${base}:${actor.tenant}:${actor.user}:thread`, id)
      dom.sessionLabel.textContent = $('current-goal').textContent = thread.goal
      $('thread-id').textContent = id
      $('current-scope').textContent = `${thread.private ? 'Private' : 'Shared'} · ${thread.mode === 'read_only' ? 'Read only' : 'Write with approval'}`
      $('parent-link').hidden = !thread.parentId
      $('details-button').hidden = $('run-bar').hidden = false
      renderHistory()
      renderRuns()
      setStatus('connecting')
      await api.follow(thread, signal, receive, setStatus)
    } catch (error) {
      if (signal.aborted) return
      setStatus('disconnected')
      notice(`Could not open thread. ${error.message}. Select it again to retry.`)
    }
  }

  function renderHistory() {
    const tools = new Map()
    let sender = 0
    for (const msg of thread.messages) {
      const text = ui.extractText(msg.content)
      if (msg.role === 'user') appendMessage('user', text, author(thread.senders[sender++]))
      if (msg.role === 'assistant') {
        if (text) appendMessage('agent', text)
        for (const call of msg.tool_calls ?? []) {
          tools.set(call.id, call.function)
        }
      }
      if (msg.role === 'tool') {
        const tool = tools.get(msg.tool_call_id)
        if (tool) appendToolEvent('call', tool.name, tool.arguments)
        appendToolEvent('result', tool?.name ?? 'Tool', text)
      }
    }
    if (thread.partial) partial = appendMessage('agent', thread.partial)
    scrollToBottom()
  }

  function author(user) {
    return user === actor.user ? 'You' : user || 'User'
  }

  function renderRuns() {
    const active = thread.runs.find(r => activeStates.includes(r.status))
    const queued = thread.runs.filter(r => r.status === 'queued')
    const current = active || queued[0] || thread.runs.at(-1)
    const state = current.status === 'sleeping' ? `Wakes ${new Date(current.wake).toLocaleString()}` : statusLabel[current.status]
    $('run-status').textContent = [state, active && queued.length ? `${queued.length} queued` : '',
      queued.at(-1)?.text.slice(0, 70), current.error].filter(Boolean).join(' · ')
    $('urgent-option').hidden = !(admin() && active?.status === 'running')
    if ($('urgent-option').hidden) $('urgent').checked = false
    dom.typingIndicator.hidden = active?.status !== 'running' || !!partial
    $('runs').replaceChildren(...thread.runs.slice().reverse().map(run => {
      const row = document.createElement('details')
      row.append(element('summary', `${statusLabel[run.status]} · ${run.actor.user} · ${run.surface} · ${run.text.slice(0, 60)}`),
        element('p', run.text), element('code', run.id))
      if (run.error) row.append(element('p', run.error, 'error'))
      if (run.answer) row.append(element('p', run.answer))
      return row
    }))
    const pending = ['parked', 'reconcile'].includes(active?.status) ? active : null
    if (decision === pending) return
    decision = pending
    $('decision').hidden = !decision
    if (!decision) return
    const reconcile = decision.status === 'reconcile'
    const call = decision.pending[0].function
    $('decision-title').textContent = `${reconcile ? 'Review interrupted action' : 'Approval requested'} · ${call.name}`
    $('decision-call').textContent = call.arguments
    $('decision-hint').textContent = !admin() ? 'An administrator must review this action.' : reconcile
      ? 'Check what happened before the interruption. Record the actual result or skip the action. It will not be repeated.'
      : `Requested by ${decision.actor.user}. Review the arguments before approving.`
    $('decision-form').hidden = !admin()
    $('observed').hidden = !reconcile
    $('observed').required = reconcile
    $('observed').value = ''
    $('allow').textContent = reconcile ? 'Record result' : 'Approve'
    $('deny').textContent = reconcile ? 'Skip action' : 'Deny'
    $('allow').disabled = $('deny').disabled = false
  }

  function finishText(text) {
    if (partial) {
      if (text) renderAnswer(partial, text)
      else partial.parentElement.remove()
      partial = null
    } else if (text) appendMessage('agent', text)
  }

  function receive({ kind, runId, data }) {
    if (kind === 'token') {
      dom.typingIndicator.hidden = true
      partial ??= appendMessage('agent', '')
      partial.dataset.raw += data.text
      renderAnswer(partial, partial.dataset.raw)
      scrollToBottom()
      return
    }
    const run = thread.runs.find(r => r.id === runId)
    switch (kind) {
      case 'queued':
        thread.runs.push({ id: runId, actor: { user: data.user }, surface: data.surface, text: data.text, status: kind })
        break
      case 'started': case 'steered':
        run.status = kind === 'started' ? 'running' : 'steered'
        appendMessage('user', data.text, author(data.user))
        break
      case 'model': finishText(data.text); return
      case 'tool_call': appendToolEvent('call', data.name, JSON.stringify(data.input)); return
      case 'tool_result':
        appendToolEvent('result', data.name, data.result)
        if (data.name === 'coding_agent') refreshIndex()
        if (data.name === 'schedule_run' && !$('details').hidden) loadSchedules()
        return
      case 'blocked': appendSystemMsg(`Blocked ${data.name}: ${data.reason}`); return
      case 'compacted': appendSystemMsg('Older messages summarized for the model.'); return
      case 'parked': case 'reconcile':
        run.status = kind
        run.step = data.step
        run.pending = [data.call ?? { function: { name: data.name, arguments: JSON.stringify(data.input, null, 2) } }]
        break
      case 'sleeping': run.status = kind; run.wake = data.until; break
      case 'approved': case 'denied':
        appendSystemMsg(`${kind === 'approved' ? 'Approved' : 'Denied'} by ${data.user}`)
        run.status = 'running'
        break
      case 'resuming': finishText(''); break
      case 'resumed': run.status = 'running'; break
      case 'failed':
        finishText('')
        run.status = kind
        run.error = data.error
        appendSystemMsg(data.error)
        break
      case 'done':
        finishText(data.answer)
        run.status = kind
        run.answer = data.answer
        break
      default: return
    }
    renderRuns()
    scrollToBottom()
    if (kind !== 'resuming') refreshIndex()
  }

  // Keep the same operation ID when the server may have accepted a send but
  // the response was lost. Editing the payload starts a separate operation.
  async function send(text) {
    if (sending || !text.trim()) return
    const { signal } = view
    const path = thread ? `/threads/${thread.id}/messages` : '/runs'
    const options = thread ? { urgent: $('urgent').checked } : {
      goal: $('goal').value.trim() || undefined, mode: $('workspace-mode').value,
      private: $('visibility').value === 'private',
    }
    const payload = { text, stream: true, ...options }
    const key = JSON.stringify(payload)
    if (retry?.key !== key) retry = { key, operationId: operationId() }
    notice()
    sending = dom.btnSend.disabled = dom.messageInput.readOnly = true
    try {
      const run = await api.request(path, { signal, body: { ...payload, operationId: retry.operationId } })
      if (signal.aborted) return
      retry = null
      dom.messageInput.value = ''
      dom.messageInput.style.height = 'auto'
      $('urgent').checked = false
      if (!thread) {
        openThread(run.threadId)
        refreshIndex()
      }
    } catch (error) {
      if (!signal.aborted) notice(`${error.message}. Send again to retry.`)
    } finally {
      if (!signal.aborted) {
        sending = dom.messageInput.readOnly = false
        dom.btnSend.disabled = dom.connStatus.classList.contains('disconnected')
        dom.messageInput.focus()
      }
    }
  }

  async function decide(allow) {
    const { signal } = view
    const { id, step, status } = decision
    const result = allow && status === 'reconcile' ? $('observed').value : undefined
    $('allow').disabled = $('deny').disabled = true
    notice()
    try {
      await api.request(`/runs/${id}/approval`, { signal, body: { operationId: operationId(), step, allow, result } })
    } catch (error) {
      if (signal.aborted) return
      if (error.status === 409) return openThread(thread.id)
      $('allow').disabled = $('deny').disabled = false
      notice(error.message)
    }
  }

  async function loadSchedules() {
    const { signal } = view
    try {
      const jobs = await api.request(`/threads/${thread.id}/schedules`, { signal })
      if (signal.aborted) return
      $('schedules').replaceChildren(...jobs.map(job => {
        const item = document.createElement('details')
        item.append(element('summary', job.name), element('code', `${job.cron} UTC`), element('p', job.text),
          element('p', job.nextRunAt ? `Next: ${new Date(job.nextRunAt).toLocaleString()}` : 'No upcoming runs'))
        if (admin()) {
          const edit = element('button', 'Edit')
          edit.onclick = () => {
            for (const key of ['name', 'cron', 'text']) $('schedule-form').elements[key].value = job[key]
            $('schedule-editor').open = true
          }
          item.append(edit)
        }
        return item
      }))
      if (!jobs.length) $('schedules').textContent = 'No schedules yet.'
    } catch (error) {
      if (!signal.aborted) $('schedule-status').textContent = error.message
    }
  }

  async function submitDetails(event) {
    event.preventDefault()
    const form = event.currentTarget
    const { signal } = view
    const schedule = form.id === 'schedule-form'
    const status = $(schedule ? 'schedule-status' : 'feedback-status')
    const body = Object.fromEntries(new FormData(form))
    if (schedule) Object.assign(body, { operationId: operationId(), threadId: thread.id })
    event.submitter.disabled = true
    status.textContent = ''
    try {
      await api.request(schedule ? '/schedules' : `/threads/${thread.id}/feedback`, { signal, body })
      if (signal.aborted) return
      form.reset()
      status.textContent = schedule ? 'Schedule saved.' : 'Feedback sent.'
      if (schedule) {
        $('schedule-editor').open = false
        loadSchedules()
      }
    } catch (error) {
      if (!signal.aborted) status.textContent = error.message
    } finally {
      event.submitter.disabled = false
    }
  }

  document.body.classList.add('durable')
  dom.btnNewSession.title = 'New thread'
  dom.btnNewSession.setAttribute('aria-label', 'New thread')
  dom.btnNewSession.onclick = () => openThread()
  $('refresh-threads').onclick = refreshIndex
  $('sign-out').onclick = () => signOut()
  $('details-button').onclick = () => toggleDetails($('details').hidden)
  $('close-details').onclick = () => toggleDetails(false)
  $('parent-link').onclick = () => openThread(thread.parentId)
  $('schedule-form').onsubmit = $('feedback-form').onsubmit = submitDetails
  $('decision-form').onsubmit = event => { event.preventDefault(); decide(true) }
  $('deny').onclick = () => decide(false)
  $('show-threads').onclick = () => {
    toggleDetails(false)
    $('show-threads').setAttribute('aria-expanded', String($('sidebar').classList.toggle('show')))
  }
  login.oncancel = event => event.preventDefault()
  $('login-form').onsubmit = event => {
    event.preventDefault()
    connect($('token').value.trim(), $('remember').checked)
  }
  const saved = sessionStorage.getItem(tokenKey)
  if (saved) connect(saved, true)
  else signOut()
  return send
}
