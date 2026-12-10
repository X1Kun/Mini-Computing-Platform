import assert from 'node:assert/strict'
import test from 'node:test'
import { changeTask, submitTask } from './api.js'

const submission = {
  key: 'retry-original',
  payload: { name: 'Render', gpu_count: 2 },
}

test('JSON gateway errors leave the original submission eligible for retry', async (t) => {
  for (const status of [502, 503, 504]) {
    await t.test(String(status), async (t) => {
      const responses = [
        Response.json({ error: { code: 'GATEWAY_ERROR', retryable: false } }, { status }),
        Response.json({ task_id: 'original' }),
      ]
      const fetch = t.mock.method(globalThis, 'fetch', async () => responses.shift())

      await assert.rejects(submitTask(submission), { retryable: true })
      assert.deepEqual(await submitTask(submission), { task_id: 'original' })
      const [first, second] = fetch.mock.calls.map((call) => call.arguments[1])
      assert.equal(second.headers['Idempotency-Key'], first.headers['Idempotency-Key'])
      assert.equal(second.body, first.body)
    })
  }
})

test('an explicit business rejection ends the submission attempt', async (t) => {
  t.mock.method(globalThis, 'fetch', async () => Response.json({
    error: { code: 'INVALID_INPUT', message: 'GPU count is invalid', retryable: false },
  }, { status: 400 }))
  await assert.rejects(submitTask(submission), {
    message: 'GPU count is invalid',
    retryable: false,
  })
})

test('task actions use the task URL and retain business error details', async (t) => {
  const fetch = t.mock.method(globalThis, 'fetch', async () => Response.json({
    error: { code: 'TASK_STATE_CONFLICT', message: 'Task is already canceled', retryable: false },
  }, { status: 409 }))

  await assert.rejects(changeTask('task/id', 'complete'), {
    code: 'TASK_STATE_CONFLICT',
    message: 'Task is already canceled',
    retryable: false,
  })
  const [path, options] = fetch.mock.calls[0].arguments
  assert.equal(path, '/api/tasks/task%2Fid/complete')
  assert.equal(options.method, 'POST')
})
