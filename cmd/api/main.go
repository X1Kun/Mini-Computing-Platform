package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/httpapi"
	"github.com/X1Kun/Mini-Computing-Platform/internal/kube"
	"github.com/X1Kun/Mini-Computing-Platform/internal/store"
	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
)

func main() {
	if err := run(); err != nil {
		slog.Error("API stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	var config kube.Config
	var workerA, workerB task.Worker
	workerA.Label, workerB.Label = "node-a", "node-b"
	flag.StringVar(&config.Context, "context", "kind-mini-ai", "kubeconfig context")
	flag.StringVar(&config.Namespace, "namespace", "mini-ai-tasks", "dedicated task namespace")
	flag.StringVar(&config.GPUResource, "gpu-resource", "demo.example.com/gpu", "GPU extended resource name")
	flag.StringVar(&config.TemplatePath, "job-template", "config/kind/gpu-job.yaml", "worker Job template")
	flag.StringVar(&config.WorkerImage, "worker-image", "", "override the worker image in the template")
	flag.StringVar(&workerA.Name, "node-a", "mini-ai-worker", "Kubernetes Node name for worker A")
	flag.StringVar(&workerB.Name, "node-b", "mini-ai-worker2", "Kubernetes Node name for worker B")
	flag.IntVar(&workerA.Capacity, "gpu-a", 4, "expected worker A capacity")
	flag.IntVar(&workerB.Capacity, "gpu-b", 2, "expected worker B capacity")
	database := flag.String("db", "data/tasks.db", "local SQLite database path")
	listen := flag.String("listen", "127.0.0.1:8080", "API listen address")
	duration := flag.Int("duration", 30, "simulated run time in positive whole seconds")
	reconcileMode := flag.String("reconcile-mode", "poll", "background reconciliation mode (poll or informer)")
	metricsPath := flag.String("kube-request-log", "", "write Kubernetes request attempt timestamps to a local JSON Lines file")
	flag.Parse()

	if *reconcileMode != "poll" && *reconcileMode != "informer" {
		return errors.New("reconcile-mode must be poll or informer")
	}
	if *duration <= 0 || workerA.Capacity <= 0 || workerB.Capacity <= 0 || workerA.Name == "" ||
		workerB.Name == "" || workerA.Name == workerB.Name || config.Namespace == "" || config.GPUResource == "" || *database == "" {
		return errors.New("the simulation duration and capacities must be positive, the worker names must be distinct, and the database, namespace and GPU resource are required")
	}
	config.WorkerNodes = []string{workerA.Name, workerB.Name}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	setup, cancel := context.WithTimeout(ctx, 12*time.Second)
	db, err := store.Open(setup, *database)
	cancel()
	if err != nil {
		return err
	}
	defer db.Close()

	if *metricsPath != "" {
		metrics, err := openRequestLog(*metricsPath)
		if err != nil {
			return err
		}
		defer metrics.Close()
		config.WrapTransport = metrics.wrap
	}

	cluster, err := kube.New(config)
	if err != nil {
		return err
	}

	manager := task.NewManager(db, cluster, config.Namespace, []task.Worker{workerA, workerB}, *duration)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if *reconcileMode == "informer" {
			manager.RunInformer(ctx, cluster.WatchCache(), 2*time.Second, 30*time.Second)
			return
		}
		manager.Run(ctx, 2*time.Second)
	}()
	defer func() {
		stop()
		<-done
	}()

	server := &http.Server{
		Addr: *listen, Handler: httpapi.New(manager),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 6 * time.Second, WriteTimeout: 12 * time.Second,
		IdleTimeout: time.Minute,
	}
	shutdownResult := make(chan error, 1)
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		shutdownResult <- server.Shutdown(shutdown)
	}()
	slog.Info("GPU task API started", "address", *listen, "context", config.Context, "namespace", config.Namespace, "reconcile_mode", *reconcileMode)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve HTTP API: %w", err)
	}
	return <-shutdownResult
}
