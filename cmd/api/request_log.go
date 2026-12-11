package main

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type requestLog struct {
	*os.File
	onError sync.Once
}

func openRequestLog(path string) (*requestLog, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return &requestLog{File: file}, nil
}

type requestAttempt struct {
	At       time.Time `json:"at"`
	Verb     string    `json:"verb"`
	Resource string    `json:"resource"`
}

type loggedTransport struct {
	next http.RoundTripper
	log  *requestLog
}

func (l *requestLog) wrap(next http.RoundTripper) http.RoundTripper {
	return loggedTransport{next: next, log: l}
}

func (t loggedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if verb, resource := readRequest(req); resource != "" {
		line, _ := json.Marshal(requestAttempt{At: time.Now().UTC(), Verb: verb, Resource: resource})
		if _, err := t.log.Write(append(line, '\n')); err != nil {
			t.log.onError.Do(func() { slog.Error("Kubernetes request log write failed", "error", err) })
		}
	}
	return t.next.RoundTrip(req)
}

func readRequest(req *http.Request) (verb, resource string) {
	if req.Method != http.MethodGet {
		return "", ""
	}
	segments := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	switch {
	case len(segments) >= 6 && segments[0] == "apis" && segments[1] == "batch":
		segments = segments[5:]
	case len(segments) >= 5 && segments[0] == "api" && segments[2] == "namespaces":
		segments = segments[4:]
	case len(segments) >= 3 && segments[0] == "api":
		segments = segments[2:]
	default:
		return "", ""
	}
	switch {
	case req.URL.Query().Get("watch") == "true":
		return "WATCH", segments[0]
	case len(segments) == 1:
		return "LIST", segments[0]
	case len(segments) == 2:
		return "GET", segments[0]
	default:
		return "", ""
	}
}
