const submissionRejections = {
  400: new Set(['INVALID_INPUT']),
  409: new Set(['IDEMPOTENCY_KEY_CONFLICT', 'CLUSTER_MISMATCH']),
}

export async function request(path, options = {}) {
  const response = await fetch(path, {
    signal: AbortSignal.timeout(12_000),
    ...options,
  })
  const body = await response.json()
  if (!response.ok) {
    const error = new Error(body?.error?.message || `HTTP ${response.status}`)
    // A gateway can fail after the task is already in SQLite.
    error.retryable = !submissionRejections[response.status]?.has(body?.error?.code)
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
