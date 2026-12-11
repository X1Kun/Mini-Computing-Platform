import { useCallback, useEffect, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { changeTask, request, submitTask } from './api'
import './style.css'

const draftKey = 'mini-ai.pending-submission'
const statuses = {
  SUBMITTING: '等待提交到集群',
  STARTING: '启动中',
  QUEUED: '排队中',
  RUNNING: '进行中',
  FINISHING: '进行中',
  CANCELING: '取消中',
  COMPLETED: '已完成',
  CANCELED: '已取消',
  FAILED: '失败',
}
const reasons = {
  Unschedulable: '等待可调度资源',
  ContainerCreating: '正在创建容器',
  POD_TERMINATING: 'Pod 正在终止',
  JOB_MISSING: '已确认的 Job 缺失，等待核实',
  JOB_NAME_CONFLICT: 'Job 的归属信息冲突',
  JOB_CREATE_UNCONFIRMED: '尚无法确认 Job 已创建',
  JOB_REJECTED: '集群拒绝创建 Job',
  GPU_REQUEST_EXCEEDS_CAPACITY: '超过单节点 GPU 容量',
}
const actionErrors = {
  TASK_NOT_FOUND: '任务已不存在。',
  TASK_STATE_CONFLICT: '当前任务状态无法执行该操作。',
  CLUSTER_MISMATCH: '当前集群与任务记录不匹配。',
}
const timeFormat = new Intl.DateTimeFormat('zh-CN', {
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
})

function formatTime(value) {
  return value ? timeFormat.format(new Date(value)) : '—'
}

function readDraft() {
  try {
    const saved = JSON.parse(sessionStorage.getItem(draftKey))
    if (typeof saved?.key === 'string' && typeof saved.payload?.name === 'string' &&
        Number.isInteger(saved.payload.gpu_count)) return saved
  } catch {
    // Submission still works if the browser disables session storage.
  }
  return null
}

function storeDraft(draft) {
  try {
    if (draft) sessionStorage.setItem(draftKey, JSON.stringify(draft))
    else sessionStorage.removeItem(draftKey)
  } catch {
    // The in-memory draft still supports retries within this page.
  }
}

function NodeCard({ node }) {
  const { allocatable_gpus: total, platform_allocated_gpus: allocated, available } = node
  const percent = total > 0 ? Math.min(100, allocated / total * 100) : 0
  return (
    <article className="node">
      <div className="node-heading">
        <div>
          <h3>{node.label}</h3>
          <small>{node.name}</small>
        </div>
        <span className={available === true ? 'availability ready' : 'availability'}>
          {available == null ? '未知' : available ? '可用' : '不可用'}
        </span>
      </div>
      <div className="allocation">
        <strong>{allocated ?? '—'} <span>/ {total ?? '—'} GPU</span></strong>
        <small>本平台已分配</small>
      </div>
      <div
        className="meter"
        role={total > 0 ? 'meter' : undefined}
        aria-label={total > 0 ? `${node.label} 本平台已分配 GPU` : undefined}
        aria-valuemin={total > 0 ? 0 : undefined}
        aria-valuemax={total > 0 ? total : undefined}
        aria-valuenow={total > 0 ? Math.min(total, allocated) : undefined}
      >
        <span style={{ width: `${percent}%` }} />
      </div>
    </article>
  )
}

function TaskActions({ task, refresh }) {
  const active = useRef(false)
  const [busy, setBusy] = useState(false)
  const [feedback, setFeedback] = useState(null)
  const terminal = ['COMPLETED', 'CANCELED', 'FAILED'].includes(task.status)
  const settled = terminal || task.phase === 'CANCELING'
  const canCancel = !settled
  const canComplete = task.status === 'RUNNING' && !task.phase &&
    !['POD_TERMINATING', 'JOB_MISSING', 'JOB_NAME_CONFLICT'].includes(task.reason)

  async function act(action) {
    if (active.current) return
    active.current = true
    setBusy(true)
    setFeedback(null)
    try {
      await changeTask(task.task_id, action)
      setFeedback({ text: action === 'complete' ? '完成信号已受理，等待任务结果。' : '取消请求已受理。' })
    } catch (error) {
      setFeedback({
        error: true,
        rejected: error.retryable === false,
        text: actionErrors[error.code] || '暂时无法确认操作结果，可以重试。',
      })
    } finally {
      await refresh()
      active.current = false
      setBusy(false)
    }
  }

  return (
    <>
      <div className="task-actions">
        {canComplete && <button type="button" disabled={busy} onClick={() => act('complete')}>提前完成</button>}
        {canCancel && <button type="button" disabled={busy} onClick={() => act('cancel')}>取消</button>}
      </div>
      {feedback && (feedback.rejected || !settled) && (
        <p className={`notice${feedback.error ? ' error' : ''}`} role="status">{feedback.text}</p>
      )}
    </>
  )
}

function TaskList({ tasks, nodes, selected, loaded, refresh }) {
  const nodeLabels = new Map(nodes.map((node) => [node.name, node.label]))
  return (
    <section className="panel task-panel" aria-labelledby="tasks-heading">
      <div className="section-heading">
        <h2 id="tasks-heading">任务列表</h2>
        {loaded && <span>{tasks.length} 项任务</span>}
      </div>
      {!tasks.length ? (
        <p className="empty">{loaded ? '提交一项任务后，可在这里查看运行状态。' : '等待任务数据…'}</p>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr><th scope="col">任务</th><th scope="col">GPU</th><th scope="col">状态</th><th scope="col">节点</th><th scope="col">时间</th><th scope="col">操作</th></tr>
            </thead>
            <tbody>
              {tasks.map((task) => (
                <tr key={task.task_id} className={task.task_id === selected ? 'selected' : undefined}>
                  <td><strong>{task.name}</strong><code>{task.task_id}</code></td>
                  <td className="gpu-cell">{task.gpu_count}</td>
                  <td>
                    <span className={`status ${task.phase === 'CANCELING' ? 'canceling' : task.status.toLowerCase()}`}>
                      {task.reason === 'GPU_REQUEST_EXCEEDS_CAPACITY'
                        ? '无法执行'
                        : statuses[task.phase || task.status] || task.status}
                    </span>
                    {task.phase !== 'FINISHING' && task.reason &&
                      <span className="reason">{reasons[task.reason] || task.reason}</span>}
                    {task.phase !== 'FINISHING' && task.message &&
                      <details><summary>详情</summary><p>{task.message}</p></details>}
                  </td>
                  <td>{nodeLabels.get(task.node) || task.node || '—'}</td>
                  <td className="timestamps">
                    <span>提交 {formatTime(task.submitted_at)}</span>
                    {task.started_at && <span>启动 {formatTime(task.started_at)}</span>}
                    {task.cancel_requested_at && <span>请求取消 {formatTime(task.cancel_requested_at)}</span>}
                    {task.finished_at && <span>结束 {formatTime(task.finished_at)}</span>}
                  </td>
                  <td><TaskActions task={task} refresh={refresh} /></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  )
}

function App() {
  const [draft, setDraft] = useState(readDraft)
  const [name, setName] = useState(draft?.payload.name || '')
  const [gpuCount, setGPUCount] = useState(draft?.payload.gpu_count || 1)
  const [busy, setBusy] = useState(false)
  const submitting = useRef(false)
  const [notice, setNotice] = useState(draft ? { text: '上一笔提交的结果待确认。重试将沿用原参数。' } : null)
  const [selected, setSelected] = useState(null)
  const [overview, setOverview] = useState(null)
  const [refreshError, setRefreshError] = useState(false)
  const refreshing = useRef(null)

  const refresh = useCallback(() => {
    if (!refreshing.current) {
      refreshing.current = request('/api/overview')
        .then((data) => { setOverview(data); setRefreshError(false) })
        .catch(() => setRefreshError(true))
        .finally(() => { refreshing.current = null })
    }
    return refreshing.current
  }, [])

  const refreshAfterAction = useCallback(async () => {
    if (refreshing.current) await refreshing.current
    await refresh()
  }, [refresh])

  useEffect(() => {
    refresh()
    const timer = setInterval(refresh, 2000)
    return () => clearInterval(timer)
  }, [refresh])

  async function submit(event) {
    event.preventDefault()
    if (submitting.current || (!draft && !name.trim())) return
    const pending = draft || {
      key: crypto.randomUUID(),
      payload: { name, gpu_count: Number(gpuCount) },
    }
    submitting.current = true
    setBusy(true)
    setDraft(pending)
    storeDraft(pending)
    setNotice(null)
    try {
      for (let attempt = 0; attempt < 3; attempt++) {
        try {
          const task = await submitTask(pending)
          storeDraft(null)
          setDraft(null)
          setName('')
          setSelected(task.task_id)
          setNotice({ text: '任务已受理，可在下方查看状态。', id: task.task_id })
          await refreshAfterAction()
          return
        } catch (error) {
          if (error.retryable === false) {
            storeDraft(null)
            setDraft(null)
            setNotice({ error: true, text: error.message })
            return
          }
          if (attempt === 2) {
            setNotice({ error: true, text: '暂时无法确认提交结果。可以用原参数重试。' })
            return
          }
          setNotice({ text: '正在使用原参数重试…' })
          await new Promise((resolve) => setTimeout(resolve, 800 * 2 ** attempt))
        }
      }
    } finally {
      submitting.current = false
      setBusy(false)
    }
  }

  const cluster = overview?.cluster
  const observation = {
    live: `更新于 ${formatTime(cluster?.observed_at)}`,
    stale: `数据已过期 · 上次采集 ${formatTime(cluster?.observed_at)}`,
    unknown: '集群观测未知',
  }
  const clusterState = refreshError && cluster?.observed_at ? 'stale' : cluster?.state || 'unknown'

  return (
    <main>
      <header className="masthead">
        <p>Mini AI Computing Platform</p>
        <h1>GPU 任务</h1>
      </header>
      {refreshError && <p className="refresh-error" role="status">暂时无法刷新概览，将自动重试。</p>}
      <div className="dashboard">
        <section className="panel submission" aria-labelledby="submit-heading">
          <h2 id="submit-heading">提交任务</h2>
          <form onSubmit={submit}>
            <label htmlFor="task-name">任务名称</label>
            <input id="task-name" required disabled={Boolean(draft)} value={name}
              placeholder="例如：模型推理测试" onChange={(event) => setName(event.target.value)} />
            <label htmlFor="gpu-count">GPU 数量</label>
            <input id="gpu-count" type="number" min={1} step={1} required
              disabled={Boolean(draft)} value={gpuCount} onChange={(event) => setGPUCount(event.target.value)} />
            <button disabled={busy || (!draft && !name.trim())} type="submit">
              {busy ? '提交中…' : draft ? '重试提交' : '提交任务'}
            </button>
          </form>
          {notice && (
            <p className={`notice${notice.error ? ' error' : ''}`} role="status">
              {notice.text}{notice.id && <code>{notice.id}</code>}
            </p>
          )}
        </section>

        <section className="panel cluster" aria-labelledby="cluster-heading">
          <div className="section-heading">
            <h2 id="cluster-heading">节点资源</h2>
            <span className={clusterState === 'stale' ? 'warning' : ''}>{observation[clusterState]}</span>
          </div>
          <div className="nodes">
            {cluster?.nodes.map((node) => <NodeCard key={node.name} node={node} />)}
          </div>
        </section>
      </div>
      <TaskList tasks={overview?.tasks ?? []} nodes={cluster?.nodes ?? []} selected={selected}
        loaded={overview != null} refresh={refreshAfterAction} />
    </main>
  )
}

createRoot(document.getElementById('root')).render(<App />)
