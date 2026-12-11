//go:build integration

package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
)

const steadyWindow = time.Minute

func TestInformerComparison(t *testing.T) {
	if os.Getenv("MINI_AI_COMPARE_RECONCILERS") != "1" {
		t.Skip("set MINI_AI_COMPARE_RECONCILERS=1 to run three paired kind measurements")
	}
	binary := buildAPI(t)
	for i, modes := range [][2]string{{"poll", "informer"}, {"informer", "poll"}, {"poll", "informer"}} {
		for _, mode := range modes {
			t.Run(fmt.Sprintf("pair%d_%s", i+1, mode), func(t *testing.T) {
				compareReconciliation(t, binary, mode)
			})
		}
	}
}

func compareReconciliation(t *testing.T, binary, mode string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	fixture := newKindFixture(t, ctx)
	kubeconfig, _ := restrictedAccount(t, ctx, fixture, "measure", "")
	directory := t.TempDir()
	dbPath, requestPath := filepath.Join(directory, "tasks.db"), filepath.Join(directory, "requests.jsonl")
	api := startAPI(t, fixture, binary, dbPath, mode, "measure", kubeconfig,
		"-reconcile-mode", mode, "-kube-request-log", requestPath)
	o := startComparisonObserver(ctx, api.url)
	t.Logf("context=%s namespace=%s mode=%s worker_duration=300s overview_cadence=%s",
		fixture.context, fixture.namespace, mode, observerCadence)
	if err := wait.PollUntilContextTimeout(ctx, observerCadence, time.Minute, true, func(context.Context) (bool, error) {
		o.mu.Lock()
		defer o.mu.Unlock()
		return !o.firstLive.IsZero(), nil
	}); err != nil {
		t.Fatalf("invalid trial: API did not publish a live overview: %v", err)
	}

	accepted := submitComparisonBatch(t, ctx, api.url)
	waitForGPUCapacity(t, ctx, fixture, []*apiProcess{api}, accepted)
	db := openIntegrationDB(t, ctx, dbPath)
	rows, err := db.List(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	a, b, waiting := comparisonGroups(t, rows, fixture.workers)
	o.watchWorkload(t, ctx, fixture)
	steadyStart := time.Now()
	timer := time.NewTimer(steadyWindow)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatalf("invalid trial: steady window did not complete: %v", ctx.Err())
	}
	steadyEnd := time.Now()
	waitForGPUCapacity(t, ctx, fixture, []*apiProcess{api}, accepted)

	var running, terminal measuredLatencies
	for _, release := range []struct {
		row    task.Task
		action string
		status task.Status
	}{
		{a[0], "complete", task.Completed}, {b[0], "cancel", task.Canceled},
		{a[1], "cancel", task.Canceled}, {b[1], "complete", task.Completed},
	} {
		var accepted task.Task
		httpJSON(t, ctx, api.url, "POST", "/api/tasks/"+release.row.ID+"/"+release.action, "", "", &accepted,
			http.StatusAccepted, http.StatusOK)
		if accepted.ID != release.row.ID {
			t.Fatalf("release returned task %s, expected %s", accepted.ID, release.row.ID)
		}
		finished := transition{release.row.ID, release.status}
		var next transition
		err := wait.PollUntilContextTimeout(ctx, observerCadence, 35*time.Second, true, func(context.Context) (bool, error) {
			o.mu.Lock()
			defer o.mu.Unlock()
			if o.watchErr != nil {
				return false, o.watchErr
			}
			for _, row := range waiting {
				key := transition{row.ID, task.Running}
				if !o.kube[key].IsZero() {
					next = key
					break
				}
			}
			return o.noActivePod(types.UID(release.row.JobUID)) &&
				!o.kube[finished].IsZero() && !o.api[finished].IsZero() &&
				next.taskID != "" && !o.api[next].IsZero(), nil
		})
		o.mu.Lock()
		terminal.add(t, finished, o.kube[finished], o.api[finished])
		running.add(t, next, o.kube[next], o.api[next])
		o.mu.Unlock()
		if err != nil {
			t.Errorf("invalid transition sequence: %s for %s: %v", release.action, release.row.ID, err)
			break
		}
		waiting = slices.DeleteFunc(waiting, func(row task.Task) bool { return row.ID == next.taskID })
	}
	end := time.Now()
	logComparison(t, o, api, requestPath, mode, steadyStart, steadyEnd, end, running, terminal)
}

func submitComparisonBatch(t *testing.T, ctx context.Context, url string) map[string]task.Task {
	t.Helper()
	const count = 12
	start := make(chan struct{})
	results := make(chan submissionResult, count)
	for i := range count {
		go func() {
			<-start
			key := fmt.Sprintf("paired-%02d", i)
			results <- retrySubmission(ctx, url, key, key, 1)
		}()
	}
	close(start)
	accepted := make(map[string]task.Task, count)
	for range count {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		accepted[result.task.ID] = result.task
	}
	if len(accepted) != count {
		t.Fatalf("expected %d task IDs, got %d", count, len(accepted))
	}
	return accepted
}

func comparisonGroups(t *testing.T, rows []task.Task, workers []task.Worker) (a, b, waiting []task.Task) {
	t.Helper()
	slices.SortFunc(rows, func(a, b task.Task) int { return strings.Compare(a.Name, b.Name) })
	for _, row := range rows {
		switch {
		case row.Status == task.Running && row.Node == workers[0].Name:
			a = append(a, row)
		case row.Status == task.Running && row.Node == workers[1].Name:
			b = append(b, row)
		case row.Status == task.Queued && row.Reason == "Unschedulable":
			waiting = append(waiting, row)
		}
	}
	if len(a) != 4 || len(b) != 2 || len(waiting) != 6 {
		t.Fatalf("invalid trial: stable task groups A=%d B=%d waiting=%d", len(a), len(b), len(waiting))
	}
	return a, b, waiting
}

type measuredLatencies struct {
	delays   []time.Duration
	skews    []time.Duration
	timeouts int
}

func (m *measuredLatencies) add(t *testing.T, key transition, kube, api time.Time) {
	t.Helper()
	if kube.IsZero() || api.IsZero() {
		m.timeouts++
		t.Logf("transition task=%s status=%s timeout kube=%t api=%t", key.taskID, key.status, !kube.IsZero(), !api.IsZero())
		return
	}
	delay := api.Sub(kube)
	t.Logf("transition task=%s status=%s delay=%s", key.taskID, key.status, delay)
	if delay < 0 {
		m.skews = append(m.skews, delay)
		return
	}
	m.delays = append(m.delays, delay)
}

func (m measuredLatencies) String() string {
	slices.Sort(m.delays)
	var p50, p95 string
	if len(m.delays) > 0 {
		p50 = m.delays[(50*len(m.delays)+99)/100-1].String()
		p95 = m.delays[(95*len(m.delays)+99)/100-1].String()
	} else {
		p50, p95 = "n/a", "n/a"
	}
	return fmt.Sprintf("samples=%d p50=%s p95=%s ordering_skew=%v timeouts=%d", len(m.delays), p50, p95, m.skews, m.timeouts)
}

type transportRead struct {
	At       time.Time
	Verb     string
	Resource string
}

func logComparison(t *testing.T, o *comparisonObserver, api *apiProcess, requestPath, mode string,
	steadyStart, steadyEnd, end time.Time, running, terminal measuredLatencies,
) {
	t.Helper()
	file, err := os.Open(requestPath)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	log, err := os.ReadFile(api.logPath)
	if err != nil {
		t.Fatal(err)
	}
	initialSync, usableSync := "n/a", "n/a"
	var usableAt time.Time
	for _, line := range strings.Split(string(log), "\n") {
		if strings.Contains(line, "informer initial sync") {
			initialSync = logAttribute(line, "elapsed")
		}
		if strings.Contains(line, "informer caches current") && usableSync == "n/a" {
			usableSync = logAttribute(line, "elapsed")
			usableAt, _ = time.Parse(time.RFC3339Nano, logAttribute(line, "at"))
		}
	}
	if mode == "informer" && (initialSync == "" || initialSync == "n/a" || usableAt.IsZero()) {
		t.Errorf("invalid trial: informer synchronization was not recorded")
	}
	o.mu.Lock()
	firstLive := o.firstLive
	stalePeriods, staleSamples, errors := summarizeHealth(o.health, steadyStart, end)
	watchErr := o.watchErr
	o.mu.Unlock()
	if watchErr != nil {
		t.Errorf("invalid trial: %v", watchErr)
	}

	startup, throughSync := map[string]int{}, map[string]int{}
	steady, release := map[string]int{}, map[string]int{}
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var measurement transportRead
		if err := json.Unmarshal(scanner.Bytes(), &measurement); err != nil {
			t.Fatalf("invalid request measurement: %v", err)
		}
		key := measurement.Verb + "/" + measurement.Resource
		if measurement.At.Before(usableAt) {
			throughSync[key]++
		}
		switch {
		case measurement.At.Before(firstLive):
			startup[key]++
		case !measurement.At.Before(steadyStart) && measurement.At.Before(steadyEnd):
			steady[key]++
		case !measurement.At.Before(steadyEnd) && measurement.At.Before(end):
			release[key]++
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	var steadyCount int
	for _, count := range steady {
		steadyCount += count
	}
	t.Logf("startup first_live=%s initial_sync=%s usable_sync=%s reads_until_live=%v reads_until_usable_cache=%v",
		firstLive.Sub(api.started), initialSync, usableSync, startup, throughSync)
	t.Logf("steady duration=%s reads_per_minute=%.1f reads=%v", steadyEnd.Sub(steadyStart),
		float64(steadyCount)/steadyEnd.Sub(steadyStart).Minutes(), steady)
	t.Logf("release duration=%s reads=%v stale_periods=%d stale_samples=%d overview_errors=%d",
		end.Sub(steadyEnd), release, stalePeriods, staleSamples, errors)
	t.Logf("running %s; terminal %s", running, terminal)
}

func logAttribute(line, key string) string {
	for _, field := range strings.Fields(line) {
		if value, ok := strings.CutPrefix(field, key+"="); ok {
			return strings.Trim(value, "\"")
		}
	}
	return ""
}

func summarizeHealth(samples []healthSample, start, end time.Time) (periods, stale, errors int) {
	previous := ""
	for _, sample := range samples {
		if sample.at.Before(start) || !sample.at.Before(end) {
			continue
		}
		switch sample.state {
		case "stale", "unknown":
			stale++
			if previous != sample.state {
				periods++
			}
		case "error":
			errors++
		}
		previous = sample.state
	}
	return periods, stale, errors
}
