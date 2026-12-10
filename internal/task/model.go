package task

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"
)

type Status string
type Phase string

const (
	Queued    Status = "QUEUED"
	Running   Status = "RUNNING"
	Completed Status = "COMPLETED"
	Canceled  Status = "CANCELED"
	Failed    Status = "FAILED"

	Submitting Phase = "SUBMITTING"
	Starting   Phase = "STARTING"
	Finishing  Phase = "FINISHING"
	Canceling  Phase = "CANCELING"
)

func (s Status) Terminal() bool { return s == Completed || s == Canceled || s == Failed }

type Task struct {
	ID                string     `json:"task_id"`
	Name              string     `json:"name"`
	GPUCount          int        `json:"gpu_count"`
	DurationSeconds   int        `json:"simulation_duration_seconds"`
	Status            Status     `json:"status"`
	Phase             Phase      `json:"phase,omitempty"`
	Reason            string     `json:"reason,omitempty"`
	Message           string     `json:"message,omitempty"`
	Node              string     `json:"node,omitempty"`
	SubmittedAt       time.Time  `json:"submitted_at"`
	StartedAt         *time.Time `json:"started_at,omitempty"`
	CancelRequestedAt *time.Time `json:"cancel_requested_at,omitempty"`
	FinishedAt        *time.Time `json:"finished_at,omitempty"`
	ObservedAt        *time.Time `json:"observed_at,omitempty"`
	ExitCode          *int       `json:"exit_code,omitempty"`

	Namespace       string     `json:"-"`
	JobName         string     `json:"-"`
	JobUID          string     `json:"-"`
	JobConfirmedAt  *time.Time `json:"-"`
	CreateAttempted bool       `json:"-"`
	Version         int64      `json:"-"`
}

type Submission struct {
	Name     string
	GPUCount int
	Key      string
}

var (
	ErrInvalid            = errors.New("invalid submission")
	ErrKeyConflict        = errors.New("idempotency key already used with different parameters")
	ErrClusterNotVerified = errors.New("cluster verification is pending")
	ErrClusterMismatch    = errors.New("task namespace UID does not match the database binding")
	ErrJobNotFound        = errors.New("job not found")
	ErrJobAlreadyExists   = errors.New("job already exists")
	ErrJobRejected        = errors.New("job creation definitively rejected")
	ErrJobChanged         = errors.New("job changed before it could be suspended")
	ErrTaskNotFound       = errors.New("task not found")
	ErrTaskStateConflict  = errors.New("action is unavailable in the current task state")
)

var keyPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

func (s Submission) Normalize() (Submission, error) {
	s.Name = strings.TrimSpace(s.Name)
	switch {
	case s.Name == "":
		return s, invalid("name must not be empty")
	case s.GPUCount < 1:
		return s, invalid("gpu_count must be a positive integer")
	case !keyPattern.MatchString(s.Key):
		return s, invalid("Idempotency-Key must contain 1–128 ASCII letters, digits, dots, underscores or hyphens")
	}
	return s, nil
}

type invalid string

func (e invalid) Error() string { return string(e) }
func (e invalid) Unwrap() error { return ErrInvalid }

type Binding struct {
	Namespace string
	UID       string
	Mismatch  bool
}

type Store interface {
	Binding(context.Context) (Binding, error)
	Bind(context.Context, Binding) (Binding, error)
	SetBindingMismatch(context.Context, Binding, bool) error
	Replay(context.Context, Submission) (saved Task, found bool, err error)
	Accept(context.Context, Submission, Task, error) (saved Task, created bool, err error)
	Get(context.Context, string) (Task, error)
	RequestCancel(context.Context, string, time.Time) (Task, error)
	List(context.Context, bool) ([]Task, error)
	Update(context.Context, Task) (updated bool, err error)
}

type Job struct {
	Name             string
	UID              string
	TaskID           string
	Status           Status
	Reason           string
	Message          string
	FinishedAt       *time.Time
	ResourceVersion  string
	SuspendRequested bool
	Suspended        bool
}

type Pod struct {
	Name          string
	JobUID        string
	Node          string
	GPUCount      int
	Terminal      bool
	Terminating   bool
	WorkerRunning bool
	StartedAt     *time.Time
	ExitCode      *int
	Reason        string
	Message       string
}

type Node struct {
	Name        string
	Allocatable int
	Available   bool
}

type Cluster interface {
	NamespaceUID(context.Context) (string, error)
	Nodes(context.Context) ([]Node, error)
	GetJob(context.Context, string) (Job, error)
	CreateJob(context.Context, Task) (Job, error)
	CreateSuspendedJob(context.Context, Task) (Job, error)
	SuspendJob(context.Context, Job) (Job, error)
	Pods(context.Context, string) ([]Pod, error)
	SignalCompletion(context.Context, string) error
}

type Worker struct {
	Label    string `json:"label"`
	Name     string `json:"name"`
	Capacity int    `json:"-"`
}

type NodeUsage struct {
	Worker
	Allocatable *int  `json:"allocatable_gpus"`
	Allocated   *int  `json:"platform_allocated_gpus"`
	Available   *bool `json:"available"`
}

type Snapshot struct {
	State      string      `json:"state"`
	ObservedAt *time.Time  `json:"observed_at"`
	Nodes      []NodeUsage `json:"nodes"`
}

type Overview struct {
	Tasks   []Task   `json:"tasks"`
	Cluster Snapshot `json:"cluster"`
}
