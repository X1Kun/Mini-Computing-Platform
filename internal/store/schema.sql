CREATE TABLE IF NOT EXISTS cluster_binding (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  namespace TEXT NOT NULL,
  uid TEXT NOT NULL,
  mismatch INTEGER NOT NULL DEFAULT 0 CHECK (mismatch IN (0, 1))
);

CREATE TABLE tasks (
  task_id TEXT PRIMARY KEY,
  idempotency_scope TEXT NOT NULL,
  idempotency_key TEXT COLLATE BINARY NOT NULL,
  request_fingerprint TEXT NOT NULL,
  name TEXT NOT NULL,
  gpu_count INTEGER NOT NULL CHECK (gpu_count > 0),
  duration_seconds INTEGER NOT NULL CHECK (duration_seconds > 0),
  namespace TEXT NOT NULL,
  job_name TEXT NOT NULL,
  job_uid TEXT NOT NULL DEFAULT '',
  job_confirmed_at TEXT,
  create_attempted INTEGER NOT NULL DEFAULT 0 CHECK (create_attempted IN (0, 1)),
  status TEXT NOT NULL CHECK (status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'CANCELED', 'FAILED')),
  phase TEXT NOT NULL DEFAULT '' CHECK (phase IN ('', 'SUBMITTING', 'STARTING', 'FINISHING', 'CANCELING')),
  reason TEXT NOT NULL DEFAULT '',
  message TEXT NOT NULL DEFAULT '',
  node TEXT NOT NULL DEFAULT '',
  submitted_at TEXT NOT NULL,
  started_at TEXT,
  cancel_requested_at TEXT,
  finished_at TEXT,
  observed_at TEXT,
  exit_code INTEGER,
  version INTEGER NOT NULL DEFAULT 1,
  UNIQUE (idempotency_scope, idempotency_key),
  UNIQUE (namespace, job_name)
);

CREATE INDEX tasks_pending ON tasks (submitted_at, task_id)
WHERE status IN ('QUEUED', 'RUNNING');
