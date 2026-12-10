package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
)

func TestAcceptRechecksPersistedNamespaceBinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "tasks.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	binding, err := db.Bind(ctx, task.Binding{Namespace: "tasks", UID: "original"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetBindingMismatch(ctx, binding, true); err != nil {
		t.Fatal(err)
	}
	input := task.Submission{Name: "new-task", GPUCount: 1, Key: "new-key"}
	candidate := task.Task{
		ID: "new", Name: input.Name, GPUCount: input.GPUCount, DurationSeconds: 60,
		Namespace: binding.Namespace, JobName: "task-new", Status: task.Queued,
		Phase: task.Submitting, SubmittedAt: time.Now().UTC(),
	}
	// Even if a caller passed its earlier cluster check, acceptance must
	// consult the persisted binding again before inserting.
	if _, _, err := db.Accept(ctx, input, candidate, nil); !errors.Is(err, task.ErrClusterMismatch) {
		t.Fatalf("acceptance ignored the persisted mismatch: %v", err)
	}
	if _, err := db.Get(ctx, candidate.ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("blocked task was unexpectedly recorded: %v", err)
	}
}

func TestReopenPreservesFinishingTaskAndSubmissionKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "tasks.db")
	original, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer original.Close()
	v3, err := os.ReadFile("testdata/schema-v3.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := original.ExecContext(ctx, string(v3)+`
		PRAGMA user_version = 3;
		INSERT INTO cluster_binding (singleton, namespace, uid, mismatch) VALUES (1, 'tasks', 'namespace-uid', 1);
	`); err != nil {
		t.Fatal(err)
	}
	input := task.Submission{Name: "render", GPUCount: 2, Key: "original-submission"}
	if _, err := original.ExecContext(ctx, `
		INSERT INTO tasks (task_id, idempotency_scope, idempotency_key, request_fingerprint, name,
			gpu_count, duration_seconds, namespace, job_name, job_uid, create_attempted,
			status, phase, submitted_at, exit_code, version)
		VALUES ('existing', 'demo', ?, ?, ?, 2, 60, 'tasks', 'task-existing', 'job-uid', 1,
			'RUNNING', 'FINISHING', '2026-12-07T04:00:00.000000000Z', 0, 5)
	`, input.Key, requestFingerprint(input), input.Name); err != nil {
		t.Fatal(err)
	}
	if _, err := original.ExecContext(ctx, `
		INSERT INTO tasks (task_id, idempotency_scope, idempotency_key, request_fingerprint, name,
			gpu_count, duration_seconds, namespace, job_name, job_uid, create_attempted,
			status, submitted_at, finished_at, exit_code, version)
		VALUES ('archived', 'demo', 'archive-key', 'archive-fingerprint', 'Done', 1, 60, 'tasks',
			'task-archived', 'archived-job-uid', 1, 'COMPLETED',
			'2026-12-07T04:00:00.000000000Z', '2026-12-07T04:01:00.000000000Z', 0, 9)
	`); err != nil {
		t.Fatal(err)
	}
	if err := original.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	replayed, found, err := db.Replay(ctx, input)
	if err != nil || !found || replayed.ID != "existing" || replayed.JobUID != "job-uid" ||
		replayed.Status != task.Running || replayed.Phase != task.Finishing || replayed.Reason != "" ||
		replayed.Version != 5 || replayed.ExitCode == nil || *replayed.ExitCode != 0 {
		t.Fatalf("reopening changed the persisted submission or outcome: %+v, found=%t, error=%v", replayed, found, err)
	}
	pending, err := db.List(ctx, true)
	if err != nil || len(pending) != 1 || pending[0].ID != replayed.ID {
		t.Fatalf("finishing task is no longer pending: %+v, %v", pending, err)
	}
	binding, err := db.Binding(ctx)
	if err != nil || binding != (task.Binding{Namespace: "tasks", UID: "namespace-uid", Mismatch: true}) {
		t.Fatalf("migration changed namespace binding: %+v, %v", binding, err)
	}
	archived, err := db.Get(ctx, "archived")
	if err != nil || archived.Status != task.Completed || archived.JobUID != "archived-job-uid" ||
		archived.Version != 9 || archived.FinishedAt == nil || archived.CancelRequestedAt != nil {
		t.Fatalf("migration changed terminal history: %+v, %v", archived, err)
	}
	if _, err := db.RequestCancel(ctx, archived.ID, time.Now()); !errors.Is(err, task.ErrTaskStateConflict) {
		t.Fatalf("completed task accepted cancellation: %v", err)
	}
	canceling, err := db.RequestCancel(ctx, replayed.ID, time.Now())
	if err != nil || canceling.Phase != task.Canceling || canceling.CancelRequestedAt == nil || canceling.Version != 6 {
		t.Fatalf("migrated task could not accept cancellation: %+v, %v", canceling, err)
	}
	replayed.Status, replayed.Phase = task.Completed, ""
	if updated, err := db.Update(ctx, replayed); updated || err != nil {
		t.Fatalf("a stale completion overwrote cancellation: updated=%v, err=%v", updated, err)
	}

	lock, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	repeatCtx, cancelRepeat := context.WithTimeout(ctx, 2*time.Second)
	defer cancelRepeat()
	repeated, err := db.RequestCancel(repeatCtx, replayed.ID, time.Now())
	if err != nil || repeated.CancelRequestedAt == nil || !repeated.CancelRequestedAt.Equal(*canceling.CancelRequestedAt) ||
		repeated.Version != canceling.Version {
		t.Fatalf("replaying an accepted cancellation should only read its original intent: %+v, %v", repeated, err)
	}
}
