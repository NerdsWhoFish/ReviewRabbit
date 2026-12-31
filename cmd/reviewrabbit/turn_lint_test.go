package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NerdsWhoFish/ReviewRabbit/internal/agenthook"
	"github.com/NerdsWhoFish/ReviewRabbit/internal/config"
)

func TestStopHookFailuresNeverHoldTheTurn(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(root)
	shortRetryWindow(t, 200*time.Millisecond)
	for _, tc := range []struct {
		name    string
		trusted []string
	}{
		{"untrusted directory", nil},
		{"unreachable broker", []string{root}},
	} {
		for _, host := range []agenthook.Host{agenthook.Claude, agenthook.Codex} {
			t.Run(tc.name+"/"+string(host), func(t *testing.T) {
				event := agenthook.Event{Host: host, Name: agenthook.Stop, CWD: root, SessionID: "session-" + tc.name}
				cfg := config.Config{DataDir: filepath.Join(root, "data"), Agent: config.Agent{Socket: "missing/agent.sock"},
					TrustedProjects: tc.trusted}
				var output, diagnostics bytes.Buffer
				if err := runHook(t.Context(), cfg, event, &output, &diagnostics); err != nil {
					t.Fatal(err)
				}
				if bytes.Contains(output.Bytes(), []byte(`"block"`)) {
					t.Fatalf("a hook failure held the turn open: %s", output.String())
				}
			})
		}
	}
}

func TestStopReportsOnlyNonContinuingTurn(t *testing.T) {
	for _, tc := range []struct {
		name, lint, feedback, reason string
		stopHookActive               bool
		paths                        []string
	}{
		{name: "plain Stop", paths: []string{"sessions", "lint/turn", "feedback/claim", "session/stop"}},
		{name: "guarded Stop", stopHookActive: true, paths: []string{"sessions", "lint/turn", "session/stop"}},
		{name: "lint continuation", lint: `{"blocked":true,"reason":"Check failed"}`, reason: "Check failed",
			paths: []string{"sessions", "lint/turn"}},
		{name: "feedback continuation", feedback: `{"id":"delivery1","text":"Please update the example"}`, reason: "Please update the example",
			paths: []string{"sessions", "lint/turn", "feedback/claim", "feedback/delivery1/ack"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := chdirTemp(t)
			const socket = "sockets/agent.sock"
			calls := make(chan string, 10)
			var activity atomic.Value
			serveAgent(t, socket, func(w http.ResponseWriter, r *http.Request) {
				path := r.URL.Path[len("/agent/v1/"):]
				calls <- path
				switch path {
				case "sessions":
					header := r.Header.Get("ReviewRabbit-Activity-At")
					activity.Store(header)
					if _, err := time.Parse(time.RFC3339Nano, header); err != nil {
						t.Errorf("missing native activity observation: %v", err)
					}
				case "lint/turn":
					response := tc.lint
					if response == "" {
						response = `{}`
					}
					_, _ = w.Write([]byte(response))
				case "feedback/claim":
					if tc.feedback == "" {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					_, _ = w.Write([]byte(tc.feedback))
				case "session/stop":
					var body map[string]time.Time
					header, _ := activity.Load().(string)
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !sameStopTime(header, body["activityAt"]) {
						t.Errorf("Stop did not match its authenticated activity: %+v %v", body, err)
					}
				}
			})
			cfg := config.Config{DataDir: filepath.Join(root, "data"), Agent: config.Agent{Socket: socket}, TrustedProjects: []string{root}}
			stop := agenthook.Event{Host: agenthook.Codex, Name: agenthook.Stop, CWD: root, SessionID: "original", StopHookActive: tc.stopHookActive}
			var stdout, stderr bytes.Buffer
			if err := runHook(t.Context(), cfg, stop, &stdout, &stderr); err != nil || stderr.Len() != 0 {
				t.Fatalf("Stop failed: %v %s", err, &stderr)
			}
			if tc.reason == "" && stdout.String() != "{}\n" || tc.reason != "" && (!bytes.Contains(stdout.Bytes(), []byte(`"block"`)) || !bytes.Contains(stdout.Bytes(), []byte(tc.reason))) {
				t.Fatalf("unexpected Stop output %s", &stdout)
			}
			var got []string
			for len(calls) > 0 {
				got = append(got, <-calls)
			}
			if !slices.Equal(got, tc.paths) {
				t.Fatalf("calls %v; want %v", got, tc.paths)
			}
		})
	}
}

func sameStopTime(header string, at time.Time) bool {
	registered, err := time.Parse(time.RFC3339Nano, header)
	return err == nil && at.Equal(registered)
}
