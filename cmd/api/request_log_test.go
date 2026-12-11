package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type failingRoundTripper struct{}

func (failingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("transport failure")
}

func TestRequestLogCountsFailedReadAttemptsByKubernetesVerb(t *testing.T) {
	path := filepath.Join(t.TempDir(), "requests.jsonl")
	log, err := openRequestLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	transport := log.wrap(failingRoundTripper{})
	for _, pair := range [][2]string{
		{http.MethodGet, "/api/v1/nodes/worker-a"},
		{http.MethodGet, "/api/v1/namespaces/test/pods"},
		{http.MethodGet, "/apis/batch/v1/namespaces/test/jobs?watch=true"},
		{http.MethodPost, "/apis/batch/v1/namespaces/test/jobs"},
	} {
		request := httptest.NewRequest(pair[0], pair[1], nil)
		if _, err := transport.RoundTrip(request); err == nil {
			t.Fatal("expected transport failure")
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 3 || !strings.Contains(lines[0], `"verb":"GET","resource":"nodes"`) ||
		!strings.Contains(lines[1], `"verb":"LIST","resource":"pods"`) ||
		!strings.Contains(lines[2], `"verb":"WATCH","resource":"jobs"`) {
		t.Fatalf("unexpected read attempts: %s", data)
	}
}
