//go:build integration

package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
)

type apiProcess struct {
	url     string
	logPath string
	started time.Time
	command *exec.Cmd
	done    chan struct{}
	waitErr error // Read after done closes.
}

func buildAPI(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	binary := filepath.Join(t.TempDir(), "mini-ai-api")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/api")
	build.Dir = filepath.Join("..", "..")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build API: %v\n%s", err, output)
	}
	return binary
}

func integrationMode() string {
	if mode := os.Getenv("MINI_AI_TEST_RECONCILE_MODE"); mode != "" {
		return mode
	}
	return "poll"
}

func startAPI(t *testing.T, fixture kindFixture, binary, database, name, contextName, kubeconfig string, extra ...string) *apiProcess {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	output, err := os.Create(filepath.Join(t.TempDir(), name+".log"))
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	args := []string{
		"-context", contextName, "-namespace", fixture.namespace, "-db", database,
		"-listen", address, "-job-template", filepath.Join("..", "..", "config", "kind", "gpu-job.yaml"),
		"-node-a", fixture.workers[0].Name, "-node-b", fixture.workers[1].Name,
		"-duration", "300", "-reconcile-mode", integrationMode(),
	}
	cmd := exec.Command(binary, append(args, extra...)...)
	if kubeconfig != "" {
		cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig)
	}
	cmd.Stdout, cmd.Stderr = output, output
	started := time.Now()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	api := &apiProcess{url: "http://" + address, logPath: output.Name(), started: started, command: cmd, done: make(chan struct{})}
	go func() {
		api.waitErr = cmd.Wait()
		close(api.done)
	}()
	t.Cleanup(func() {
		if err := api.kill(); err != nil {
			t.Errorf("stop API %s: %v", name, err)
		}
		if t.Failed() {
			if log, err := os.ReadFile(output.Name()); err == nil {
				t.Logf("API %s (PID %d) log:\n%s", name, cmd.Process.Pid, log)
			}
		}
	})
	return api
}

func (api *apiProcess) kill() error {
	if err := api.command.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	select {
	case <-api.done:
		var exit *exec.ExitError
		if errors.As(api.waitErr, &exit) {
			if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signal() == syscall.SIGKILL {
				return nil
			}
		}
		return fmt.Errorf("API PID %d did not exit through SIGKILL: %v", api.command.Process.Pid, api.waitErr)
	case <-time.After(10 * time.Second):
		return fmt.Errorf("API PID %d did not exit after SIGKILL", api.command.Process.Pid)
	}
}

func waitForLiveAPIs(t *testing.T, ctx context.Context, apis ...*apiProcess) {
	t.Helper()
	var last string
	err := wait.PollUntilContextTimeout(ctx, time.Second, 90*time.Second, true, func(ctx context.Context) (bool, error) {
		for _, api := range apis {
			select {
			case <-api.done:
				return false, fmt.Errorf("API PID %d exited: %v", api.command.Process.Pid, api.waitErr)
			default:
			}
			overview, err := readOverview(ctx, api.url)
			if err != nil || overview.Cluster.State != "live" {
				last = fmt.Sprintf("PID %d cluster=%q err=%v", api.command.Process.Pid, overview.Cluster.State, err)
				return false, nil
			}
			if integrationMode() == "informer" {
				output, err := os.ReadFile(api.logPath)
				if err != nil || !bytes.Contains(output, []byte("informer caches current")) {
					last = fmt.Sprintf("PID %d informer caches have not converged, err=%v", api.command.Process.Pid, err)
					return false, nil
				}
			}
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("wait for live API processes: %v (%s)", err, last)
	}
}
