package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	"github.com/mattn/go-sqlite3"
)

//go:embed schema.sql
var schema string

const (
	schemaVersion  = 4
	demoScope      = "demo"
	busyTimeout    = 5 * time.Second
	defaultBusySQL = "PRAGMA busy_timeout = 5000"
	// Fixed-width UTC timestamps preserve chronological SQL ordering.
	timeLayout  = "2006-01-02T15:04:05.000000000Z"
	taskColumns = `task_id, name, gpu_count, duration_seconds, namespace, job_name,
		job_uid, job_confirmed_at, create_attempted, status, phase, reason, message, node,
		submitted_at, started_at, finished_at, observed_at, exit_code, version, cancel_requested_at`
)

type SQLite struct{ db *sql.DB }

func Open(ctx context.Context, path string) (*SQLite, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(absolute), 0o750); err != nil {
		return nil, err
	}
	dsn := url.URL{Scheme: "file", Path: absolute, RawQuery: "_synchronous=FULL&_busy_timeout=5000&_txlock=immediate"}
	db, err := sql.Open("sqlite3", dsn.String())
	if err != nil {
		return nil, err
	}
	s := &SQLite{db: db}
	// WAL is a database setting. Set it here so opening a pooled connection
	// during a request does not execute PRAGMA journal_mode with a fixed wait.
	if err := s.retryWrite(ctx, func(conn *sql.Conn) error {
		var mode string
		if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode = WAL").Scan(&mode); err != nil {
			return err
		}
		if mode != "wal" {
			return fmt.Errorf("got journal mode %q, expected wal", mode)
		}
		return nil
	}); err != nil {
		db.Close()
		return nil, fmt.Errorf("enable SQLite WAL: %w", err)
	}
	if err := s.initSchema(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize SQLite schema: %w", err)
	}
	return s, nil
}

func (s *SQLite) Close() error { return s.db.Close() }

func (s *SQLite) initSchema(ctx context.Context) error {
	return s.write(ctx, func(tx *sql.Tx) error {
		var version int
		if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
			return err
		}
		switch version {
		case 0:
			if _, err := tx.ExecContext(ctx, schema); err != nil {
				return err
			}
		case 3:
			if err := migrateV3(ctx, tx); err != nil {
				return err
			}
		case schemaVersion:
			return nil
		default:
			return fmt.Errorf("unsupported SQLite schema version %d (expected %d). Use a new -db path", version, schemaVersion)
		}
		_, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", schemaVersion))
		return err
	})
}

func migrateV3(ctx context.Context, tx *sql.Tx) error {
	// Rebuild the table to extend the status and phase CHECK constraints.
	if _, err := tx.ExecContext(ctx, `DROP INDEX tasks_pending;
		ALTER TABLE tasks RENAME TO tasks_v3;`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return err
	}
	const columns = `task_id, idempotency_scope, idempotency_key, request_fingerprint,
		name, gpu_count, duration_seconds, namespace, job_name, job_uid, job_confirmed_at,
		create_attempted, status, phase, reason, message, node, submitted_at, started_at,
		finished_at, observed_at, exit_code, version`
	if _, err := tx.ExecContext(ctx, "INSERT INTO tasks ("+columns+") SELECT "+columns+" FROM tasks_v3"); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "DROP TABLE tasks_v3")
	return err
}

func (s *SQLite) Binding(ctx context.Context) (task.Binding, error) {
	return readBinding(ctx, s.db)
}

type querier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readBinding(ctx context.Context, q querier) (task.Binding, error) {
	var binding task.Binding
	err := q.QueryRowContext(ctx, "SELECT namespace, uid, mismatch FROM cluster_binding WHERE singleton = 1").
		Scan(&binding.Namespace, &binding.UID, &binding.Mismatch)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return binding, err
}

func (s *SQLite) Bind(ctx context.Context, candidate task.Binding) (task.Binding, error) {
	var binding task.Binding
	err := s.write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO cluster_binding (singleton, namespace, uid)
			VALUES (1, ?, ?) ON CONFLICT(singleton) DO NOTHING`, candidate.Namespace, candidate.UID)
		if err != nil {
			return err
		}
		binding, err = readBinding(ctx, tx)
		return err
	})
	return binding, err
}

func (s *SQLite) SetBindingMismatch(ctx context.Context, expected task.Binding, mismatch bool) error {
	return s.write(ctx, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE cluster_binding SET mismatch = ?
			WHERE singleton = 1 AND namespace = ? AND uid = ?`, mismatch, expected.Namespace, expected.UID)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err == nil && count != 1 {
			return task.ErrClusterMismatch
		}
		return err
	})
}

func (s *SQLite) Accept(ctx context.Context, input task.Submission, candidate task.Task, gate error) (task.Task, bool, error) {
	var saved task.Task
	var created bool
	fingerprint := requestFingerprint(input)
	err := s.write(ctx, func(tx *sql.Tx) error {
		created = false
		existing, found, err := replay(ctx, tx, input.Key, fingerprint)
		if found || err != nil {
			saved = existing
			return err
		}
		if gate != nil {
			return gate
		}
		binding, err := readBinding(ctx, tx)
		if err != nil {
			return err
		}
		if binding.UID == "" {
			return task.ErrClusterNotVerified
		}
		if binding.Mismatch || binding.Namespace != candidate.Namespace {
			return task.ErrClusterMismatch
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO tasks (task_id, idempotency_scope, idempotency_key,
			request_fingerprint, name, gpu_count, duration_seconds, namespace, job_name, status, phase,
			reason, message, submitted_at, finished_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			candidate.ID, demoScope, input.Key, fingerprint, candidate.Name, candidate.GPUCount,
			candidate.DurationSeconds, candidate.Namespace, candidate.JobName, candidate.Status,
			candidate.Phase, candidate.Reason, candidate.Message,
			candidate.SubmittedAt.UTC().Format(timeLayout), date(candidate.FinishedAt))
		if err == nil {
			saved, created = candidate, true
			saved.Version = 1
		}
		return err
	})
	if err != nil {
		return task.Task{}, false, err
	}
	return saved, created, nil
}

func (s *SQLite) Replay(ctx context.Context, input task.Submission) (task.Task, bool, error) {
	return replay(ctx, s.db, input.Key, requestFingerprint(input))
}

func requestFingerprint(input task.Submission) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strconv.Itoa(input.GPUCount)+"\x00"+input.Name)))
}

func replay(ctx context.Context, q querier, key, fingerprint string) (task.Task, bool, error) {
	const byKey = " FROM tasks WHERE idempotency_scope = ? AND idempotency_key = ?"
	var existingFingerprint string
	err := q.QueryRowContext(ctx, "SELECT request_fingerprint"+byKey, demoScope, key).Scan(&existingFingerprint)
	if errors.Is(err, sql.ErrNoRows) {
		return task.Task{}, false, nil
	}
	if err != nil {
		return task.Task{}, false, err
	}
	if existingFingerprint != fingerprint {
		return task.Task{}, false, task.ErrKeyConflict
	}
	saved, err := scanTask(q.QueryRowContext(ctx, "SELECT "+taskColumns+byKey, demoScope, key))
	return saved, err == nil, err
}

func (s *SQLite) Get(ctx context.Context, id string) (task.Task, error) {
	return getTask(ctx, s.db, id)
}

func getTask(ctx context.Context, q querier, id string) (task.Task, error) {
	t, err := scanTask(q.QueryRowContext(ctx, "SELECT "+taskColumns+" FROM tasks WHERE task_id = ?", id))
	if errors.Is(err, sql.ErrNoRows) {
		return t, fmt.Errorf("%w: %w", task.ErrTaskNotFound, err)
	}
	return t, err
}

func (s *SQLite) RequestCancel(ctx context.Context, id string, now time.Time) (task.Task, error) {
	saved, err := s.Get(ctx, id)
	if err != nil {
		return task.Task{}, err
	}
	needed, err := needsCancellation(saved)
	if err != nil || !needed {
		return saved, err
	}

	err = s.write(ctx, func(tx *sql.Tx) error {
		t, err := getTask(ctx, tx, id)
		if err != nil {
			return err
		}
		saved = t
		needed, err := needsCancellation(t)
		if err != nil || !needed {
			return err
		}
		// The immediate transaction holds the write lock from the read through commit.
		result, err := tx.ExecContext(ctx, `UPDATE tasks SET cancel_requested_at = ?, phase = ?,
			reason = '', message = '', version = version + 1
			WHERE task_id = ? AND version = ? AND cancel_requested_at IS NULL`, date(&now), task.Canceling, id, t.Version)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if count != 1 {
			return errors.New("cancellation update did not match the current task")
		}
		saved.CancelRequestedAt, saved.Phase = &now, task.Canceling
		saved.Reason, saved.Message = "", ""
		saved.Version++
		return nil
	})
	if err != nil {
		return task.Task{}, err
	}
	return saved, nil
}

func needsCancellation(t task.Task) (bool, error) {
	switch {
	case t.Status == task.Canceled:
		return false, nil
	case t.Status.Terminal():
		return false, task.ErrTaskStateConflict
	default:
		return t.CancelRequestedAt == nil, nil
	}
}

func (s *SQLite) List(ctx context.Context, pendingOnly bool) ([]task.Task, error) {
	query := "SELECT " + taskColumns + " FROM tasks"
	if pendingOnly {
		query += " WHERE status IN ('QUEUED', 'RUNNING') ORDER BY submitted_at, task_id"
	} else {
		query += " ORDER BY submitted_at DESC, task_id"
	}
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tasks := make([]task.Task, 0)
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

func (s *SQLite) Update(ctx context.Context, t task.Task) (bool, error) {
	var updated bool
	err := s.write(ctx, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE tasks SET job_uid = ?, job_confirmed_at = ?,
			create_attempted = ?, status = ?, phase = ?, reason = ?, message = ?, node = ?,
			started_at = ?, finished_at = ?, observed_at = ?, exit_code = ?, version = version + 1
			WHERE task_id = ? AND version = ? AND status IN ('QUEUED', 'RUNNING')
				AND cancel_requested_at IS ?`,
			t.JobUID, date(t.JobConfirmedAt), t.CreateAttempted, t.Status, t.Phase, t.Reason, t.Message, t.Node,
			date(t.StartedAt), date(t.FinishedAt), date(t.ObservedAt), t.ExitCode,
			t.ID, t.Version, date(t.CancelRequestedAt))
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		updated = count == 1
		return err
	})
	return updated && err == nil, err
}

type scanner interface{ Scan(...any) error }

func scanTask(row scanner) (task.Task, error) {
	var t task.Task
	var submitted string
	var confirmed, started, finished, observed, cancelRequested sql.NullString
	err := row.Scan(&t.ID, &t.Name, &t.GPUCount, &t.DurationSeconds, &t.Namespace, &t.JobName, &t.JobUID,
		&confirmed, &t.CreateAttempted, &t.Status, &t.Phase, &t.Reason, &t.Message, &t.Node,
		&submitted, &started, &finished, &observed, &t.ExitCode, &t.Version, &cancelRequested)
	if err != nil {
		return t, err
	}
	t.SubmittedAt, err = time.Parse(timeLayout, submitted)
	if err != nil {
		return t, err
	}
	for _, field := range []struct {
		value sql.NullString
		dest  **time.Time
	}{
		{confirmed, &t.JobConfirmedAt}, {started, &t.StartedAt},
		{finished, &t.FinishedAt}, {observed, &t.ObservedAt},
		{cancelRequested, &t.CancelRequestedAt},
	} {
		if field.value.Valid {
			parsed, err := time.Parse(timeLayout, field.value.String)
			if err != nil {
				return t, err
			}
			*field.dest = &parsed
		}
	}
	return t, nil
}

func date(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC().Format(timeLayout)
}

// The driver's immediate transaction mode acquires the write lock before any read.
func (s *SQLite) write(ctx context.Context, fn func(*sql.Tx) error) error {
	return s.retryWrite(ctx, func(conn *sql.Conn) error {
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := fn(tx); err != nil {
			return err
		}
		return tx.Commit()
	})
}

func (s *SQLite) retryWrite(ctx context.Context, fn func(*sql.Conn) error) error {
	for {
		err := s.withWriteConn(ctx, fn)
		var sqliteErr sqlite3.Error
		if !errors.As(err, &sqliteErr) || sqliteErr.Code != sqlite3.ErrBusy {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (s *SQLite) withWriteConn(ctx context.Context, fn func(*sql.Conn) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return context.DeadlineExceeded
		}
		if remaining < busyTimeout {
			// SQLite's native busy handler can keep waiting after Go's context
			// expires. Limit it on this connection before starting the write.
			wait := fmt.Sprintf("PRAGMA busy_timeout = %d", remaining.Milliseconds())
			if _, err := conn.ExecContext(ctx, wait); err != nil {
				return err
			}
			defer conn.ExecContext(context.Background(), defaultBusySQL)
		}
	}
	return fn(conn)
}
