const knownRejections = {
  400: new Set(['INVALID_INPUT']),
  404: new Set(['TASK_NOT_FOUND']),
  409: new Set(['IDEMPOTENCY_KEY_CONFLICT', 'CLUSTER_MISMATCH', 'TASK_STATE_CONFLICT']),
}

export async function request(path, options = {}) {
  const response = await fetch(path, {
    signal: AbortSignal.timeout(12_000),
    ...options,
  })
  const body = await response.json()
  if (!response.ok) {
    const error = new Error(body?.error?.message || `HTTP ${response.status}`)
    // A gateway can fail after the action has already taken effect.
    error.code = body?.error?.code
    error.retryable = !knownRejections[response.status]?.has(error.code)
    throw error
  }
  return body
}

export function submitTask({ key, payload }) {
  return request('/api/tasks', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key },
    body: JSON.stringify(payload),
  })
}

export function changeTask(id, action) {
  return request(`/api/tasks/${encodeURIComponent(id)}/${action}`, { method: 'POST' })
}
