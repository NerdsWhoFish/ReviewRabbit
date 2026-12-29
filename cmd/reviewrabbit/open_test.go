package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/NerdsWhoFish/ReviewRabbit/internal/cli"
	"github.com/NerdsWhoFish/ReviewRabbit/internal/config"
	"github.com/NerdsWhoFish/ReviewRabbit/internal/review"
)

func TestAgentOpen(t *testing.T) {
	root := chdirTemp(t)
	dir, err := os.MkdirTemp("/tmp", "inbox-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv("REVIEWRABBIT_PORT", "")
	t.Setenv("REVIEWRABBIT_OTLP_ENDPOINT", "")
	t.Setenv("REVIEWRABBIT_AGENT_TOKEN", "")
	t.Setenv("CODEX_THREAD_ID", "private-thread")
	conf := filepath.Join(dir, "config.yaml")
	body := "listen: {address: 0.0.0.0, port: 41414}\nagent: {default_mode: non-blocking}\ninbox: {auto_open: false}\ntrusted_projects: [" + root + "]\n"
	if err := os.WriteFile(conf, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(conf)
	if err != nil {
		t.Fatal(err)
	}
	ops, closeNavigation := reviewOperations(cfg)
	t.Cleanup(closeNavigation)
	service, err := review.OpenService(cfg.DataDir, ops)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = service.Close() })
	serveAgent(t, cfg.Agent.Socket, service.AgentAPI().ServeHTTP)

	var opened []string
	var launchErr error
	var out, logs bytes.Buffer
	run := func(args ...string) error {
		out.Reset()
		logs.Reset()
		app := cli.New(nil, agentOpenCommand(func(ctx context.Context, link string) error {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("unbounded launch")
			}
			opened = append(opened, link)
			return launchErr
		}))
		app.Writer, app.ErrWriter = &out, &logs
		return app.Run(t.Context(), append([]string{"reviewrabbit", "--config", conf, "open"}, args...))
	}
	if err := run("https://example.org"); err == nil || len(opened) != 0 {
		t.Fatal("accepted a caller-supplied URL")
	}
	if err := run("--print-url"); err != nil || len(opened) != 0 {
		t.Fatalf("print only: opened %v, error %v", opened, err)
	}
	inbox, err := service.Inbox()
	if err != nil || len(inbox.Sessions) != 1 || len(inbox.Reviews) != 0 {
		t.Fatalf("expected one visible session without reviews: %+v, %v", inbox, err)
	}
	id := inbox.Sessions[0].ID
	want := "http://127.0.0.1:41414/#session=" + id
	if out.String() != want+"\n" {
		t.Fatalf("link = %q, want %q", out.String(), want)
	}
	if err := run(); err != nil || len(opened) != 1 || opened[0] != want {
		t.Fatalf("explicit open: opened %v, error %v", opened, err)
	}
	launchErr = errors.New("private launcher details")
	if err := run(); err == nil || strings.Contains(err.Error(), "private") || out.String() != want+"\n" {
		t.Fatalf("failed launch: output %q, error %v", out.String(), err)
	}
	if !strings.Contains(logs.String(), `"reviewhatch.outcome":"failed"`) || !strings.Contains(logs.String(), "trace_id") ||
		strings.Contains(logs.String(), id) || strings.Contains(logs.String(), "private") {
		t.Fatalf("unexpected launch logs: %s", &logs)
	}
	t.Setenv("REVIEWRABBIT_AGENT_TOKEN", strings.Repeat("z", 32))
	if err := run(); err == nil || len(opened) != 2 || out.Len() != 0 {
		t.Fatal("unauthorized request reached the launcher or returned a link")
	}
}

func TestInboxLinks(t *testing.T) {
	listen := config.Listen{Address: "::1", Port: "41871"}
	if got := inboxLink(listen, "", ""); got != "http://[::1]:41871/" {
		t.Fatalf("older broker link = %q", got)
	}
	if got := inboxLink(listen, "s1", "r1"); got != "http://[::1]:41871/#review=r1&session=s1" {
		t.Fatalf("full change link = %q", got)
	}
}
