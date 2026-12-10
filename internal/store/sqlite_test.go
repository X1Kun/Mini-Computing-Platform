package store

import (
	"context"
	"database/sql"
	"errors"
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
	original, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer original.Close()
	input := task.Submission{Name: "render", GPUCount: 2, Key: "original-submission"}
	if _, err := original.db.ExecContext(ctx, `
		INSERT INTO tasks (task_id, idempotency_scope, idempotency_key, request_fingerprint, name,
			gpu_count, duration_seconds, namespace, job_name, job_uid, create_attempted,
			status, phase, submitted_at, exit_code, version)
		VALUES ('existing', 'demo', ?, ?, ?, 2, 60, 'tasks', 'task-existing', 'job-uid', 1,
			'RUNNING', 'FINISHING', '2026-12-07T04:00:00.000000000Z', 0, 5)
	`, input.Key, requestFingerprint(input), input.Name); err != nil {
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
}
