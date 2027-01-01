package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NerdsWhoFish/ReviewRabbit/internal/agenthook"
	"github.com/NerdsWhoFish/ReviewRabbit/internal/config"
	"github.com/NerdsWhoFish/ReviewRabbit/internal/prompts"
	"github.com/NerdsWhoFish/ReviewRabbit/internal/review"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

type codexWakeRPC struct {
	ID     int    `json:"id"`
	Method string `json:"method"`
	Params struct {
		ThreadID        string `json:"threadId"`
		ExpectedTurnID  string `json:"expectedTurnId"`
		ClientMessageID string `json:"clientUserMessageId"`
		ExcludeTurns    *bool  `json:"excludeTurns"`
		IncludeTurns    *bool  `json:"includeTurns"`
		Input           []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"input"`
	} `json:"params"`
}

func serveWakeAppServer(t *testing.T, socket string, methods []string, respond func(codexWakeRPC) map[string]any) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	serveAgent(t, socket, func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = conn.CloseNow() }()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		for _, method := range append([]string{"initialize", "initialized"}, methods...) {
			var req codexWakeRPC
			if err := wsjson.Read(ctx, conn, &req); err != nil || req.Method != method {
				t.Errorf("expected %q, got %q (%v)", method, req.Method, err)
				return
			}
			if method == "initialized" {
				continue
			}
			reply := map[string]any{"result": struct{}{}}
			if method != "initialize" {
				reply = respond(req)
			}
			if reply == nil {
				return // Lost reply, after receiving the RPC.
			}
			reply["id"] = req.ID
			if err := wsjson.Write(ctx, conn, reply); err != nil {
				t.Error(err)
				return
			}
		}
		var extra codexWakeRPC
		if err := wsjson.Read(ctx, conn, &extra); err == nil {
			t.Errorf("unexpected native RPC %q", extra.Method)
		}
	})
	return done
}

func codexWakeThread(id, root, status string) map[string]any {
	return map[string]any{"result": map[string]any{"thread": map[string]any{
		"id": id, "cwd": root, "status": map[string]any{"type": status},
	}}}
}

func codexWakeAccepted(id string) map[string]any {
	return map[string]any{"result": map[string]any{"queuedSubmission": map[string]string{"id": "native-queue-entry", "clientUserMessageId": id}}}
}

func TestCodexWakeChecksThreadAndConservativelyClassifiesQueueReplies(t *testing.T) {
	for _, tc := range []struct {
		name, status, queueReply, resumeReply string
		route                                 review.WakeRoute
		want                                  review.WakeResult
	}{
		{name: "idle", status: "idle", queueReply: "accepted", want: review.WakeAccepted},
		{name: "cold", status: "notLoaded", queueReply: "accepted", resumeReply: "accepted", want: review.WakeAccepted},
		{name: "active after Stop", status: "active", want: review.WakeDeferred},
		{name: "cold impression during fresh activity", status: "notLoaded", route: review.WakeReview, want: review.WakeDeferred},
		{name: "ordinary review still queues", status: "active", queueReply: "accepted", route: review.WakeReview, want: review.WakeAccepted},
		{name: "detached still queues", status: "active", queueReply: "accepted", route: review.WakeDetached, want: review.WakeAccepted},
		{name: "unknown status", status: "systemError", want: review.WakeDeferred},
		{name: "missing status", want: review.WakeDeferred},
		{name: "older reservation", status: "idle", want: review.WakeDeferred},
		{name: "wrong thread", status: "idle", want: review.WakeFailed},
		{name: "workspace escapes via symlink", status: "idle", want: review.WakeFailed},
		{name: "lookup miss", want: review.WakeRetry},
		{name: "explicit rejection", status: "notLoaded", queueReply: "rejected", want: review.WakeRetry},
		{name: "inbound overload before dispatch", status: "notLoaded", queueReply: "overloaded", want: review.WakeRetry},
		{name: "internal error could be after enqueue", status: "notLoaded", queueReply: "internal", want: review.WakeUnconfirmed},
		{name: "malformed error", status: "notLoaded", queueReply: "malformed error", want: review.WakeUnconfirmed},
		{name: "lost reply", status: "notLoaded", queueReply: "lost", want: review.WakeUnconfirmed},
		{name: "bad queue echo", status: "notLoaded", queueReply: "bad echo", want: review.WakeUnconfirmed},
		{name: "resume rejected after acceptance", status: "notLoaded", queueReply: "accepted", resumeReply: "rejected", want: review.WakeUnconfirmed},
		{name: "resume malformed after acceptance", status: "notLoaded", queueReply: "accepted", resumeReply: "malformed", want: review.WakeUnconfirmed},
		{name: "end after queue acceptance", status: "notLoaded", queueReply: "accepted", want: review.WakeUnconfirmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := chdirTemp(t)
			session := review.Session{Agent: "codex", NativeID: "original-thread", Root: root}
			const socket = "sockets/host.sock"
			message := review.Feedback{ID: "delivery-123", Text: "ReviewRabbit feedback\n\nReject the empty input."}
			route := tc.route
			if route == "" {
				route = review.WakePostStop
			}
			checks := 0
			request := review.WakeRequest{Feedback: message, Route: route, AllowResume: tc.name != "cold impression during fresh activity", CanSend: func() bool {
				checks++
				return tc.name != "older reservation" && (tc.name != "end after queue acceptance" || checks == 1)
			}}
			if tc.name == "idle" && wakeAgent(t.Context(), socket, session, request) != review.WakeRetry {
				t.Fatal("unavailable socket was not a safe miss")
			}
			methods := []string{"thread/read"}
			if tc.queueReply != "" {
				methods = append(methods, "thread/queue/add")
			}
			if tc.resumeReply != "" {
				methods = append(methods, "thread/resume")
			}
			threadID, threadRoot := session.NativeID, root
			if tc.name == "wrong thread" {
				threadID = "different-thread"
			}
			if tc.name == "workspace escapes via symlink" {
				threadRoot = filepath.Join(root, "outside")
				if err := os.Symlink(t.TempDir(), threadRoot); err != nil {
					t.Fatal(err)
				}
			}
			rejected := map[string]any{"error": map[string]any{"code": -32600, "message": "queue cannot contain more than 100 submissions"}}
			done := serveWakeAppServer(t, socket, methods, func(req codexWakeRPC) map[string]any {
				if req.Params.ThreadID != session.NativeID {
					t.Errorf("RPC went to %q instead of original thread", req.Params.ThreadID)
				}
				switch req.Method {
				case "thread/read":
					if req.Params.IncludeTurns == nil || *req.Params.IncludeTurns {
						t.Error("expected metadata-only lookup")
					}
					if tc.name == "lookup miss" {
						return map[string]any{"error": map[string]any{"code": -32600, "message": "no saved thread"}}
					}
					return codexWakeThread(threadID, threadRoot, tc.status)
				case "thread/queue/add":
					if req.Params.ClientMessageID != message.ID || len(req.Params.Input) != 1 || req.Params.Input[0].Type != "text" || req.Params.Input[0].Text != message.Text {
						t.Errorf("wrong queue delivery: %+v", req.Params)
					}
					switch tc.queueReply {
					case "rejected":
						return rejected
					case "overloaded":
						return map[string]any{"error": map[string]any{"code": -32001, "message": "Server overloaded; retry later."}}
					case "internal":
						return map[string]any{"error": map[string]any{"code": -32603, "message": "could not send result"}}
					case "malformed error":
						return map[string]any{"error": map[string]any{"code": -32600}}
					case "lost":
						return nil
					case "bad echo":
						return codexWakeAccepted("different-delivery")
					}
					return codexWakeAccepted(message.ID)
				case "thread/resume":
					if req.Params.ExcludeTurns == nil || !*req.Params.ExcludeTurns {
						t.Error("cold resume requested turn history")
					}
					switch tc.resumeReply {
					case "rejected":
						return rejected
					case "malformed":
						return map[string]any{"result": nil}
					}
					return codexWakeThread(threadID, threadRoot, "idle")
				}
				return nil
			})
			got := wakeAgent(t.Context(), socket, session, request)
			select {
			case <-done:
			case <-time.After(4 * time.Second):
				t.Fatal("did not observe the expected host connection closing")
			}
			if got != tc.want {
				t.Fatalf("wake result = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestCodexPostStopRequestChangesQueuesOriginalFeedback(t *testing.T) {
	testCodexRequestChangesWake(t, true)
}

func TestCodexDetachedWakeWithoutStopResumesColdThread(t *testing.T) {
	testCodexRequestChangesWake(t, false)
}

func testCodexRequestChangesWake(t *testing.T, stopped bool) {
	t.Helper()
	root := chdirTemp(t)
	cfg := config.Config{DataDir: filepath.Join(root, "data"), PromptsDir: filepath.Join(root, "prompts"),
		TrustedProjects: []string{root}, Agent: config.Agent{Socket: "sockets/agent.sock"}}
	if err := (prompts.Library{Dir: cfg.PromptsDir}).Seed(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(cfg.DataDir, "snapshots"), 0700); err != nil {
		t.Fatal(err)
	}
	ops, cleanup := reviewOperations(cfg)
	t.Cleanup(cleanup)
	s, err := review.OpenService(cfg.DataDir, ops)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	serveAgent(t, cfg.Agent.Socket, s.AgentAPI().ServeHTTP)
	stop := agenthook.Event{Host: agenthook.Codex, Name: agenthook.Stop, SessionID: "thread-one", CWD: root}
	token, err := sessionToken(cfg, stop, root)
	if err != nil {
		t.Fatal(err)
	}
	client := newAgentClient(cfg.Agent.Socket, token)
	edit := agenthook.Event{Host: agenthook.Codex, Name: agenthook.PreToolUse, SessionID: stop.SessionID, CWD: root}
	if err := registerHookActivity(t.Context(), client, edit, root, time.Now().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	owner, err := s.Agent(token)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	waitCtx, abandon := context.WithCancel(ctx)
	defer abandon()
	ended := make(chan error, 1)
	go func() {
		verdict, err := s.Submit(waitCtx, owner, review.Proposal{RequestID: "edit", Kind: "edit", Title: "Add text", ReserveFeedback: true,
			Files: []review.File{{Path: "example.txt", After: new("new\n")}}})
		if err == nil {
			err = fmt.Errorf("edit returned before a decision: %s (%s)", verdict.Status, verdict.Reason)
		}
		ended <- err
	}()
	var pending review.Summary
	for pending.ID == "" {
		changed := s.Changed()
		inbox, err := s.Inbox()
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range inbox.Reviews {
			if item.Status == review.Pending {
				pending = item
			}
		}
		if pending.ID == "" {
			select {
			case <-changed:
			case err := <-ended:
				t.Fatalf("submission ended before a review: %v", err)
			case <-ctx.Done():
				t.Fatal("edit did not reach the Inbox")
			}
		}
	}
	abandon()
	if err := <-ended; !errors.Is(err, context.Canceled) {
		t.Fatalf("edit did not detach: %v", err)
	}
	if stopped {
		var output, diagnostics bytes.Buffer
		if err := runHook(ctx, cfg, stop, &output, &diagnostics); err != nil || output.String() != "{}\n" || diagnostics.Len() != 0 {
			t.Fatalf("Stop output %q, diagnostics %q, error %v", output.String(), diagnostics.String(), err)
		}
	}
	const note = "Keep the empty-input case explicit."
	body := `{"revision":"` + pending.Revision + `","action":"request_changes","comments":[{"path":"example.txt","side":"new","line":1,"body":"` + note + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "http://localhost/api/reviews/"+pending.ID+"/decision", strings.NewReader(body))
	req.Header.Set("Origin", "http://localhost")
	res := httptest.NewRecorder()
	s.Browser(http.NotFoundHandler(), review.BrowserAccess{}).ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("verdict response %d: %s", res.Code, res.Body)
	}
	const codexSocket = "sockets/codex.sock"
	methods := []string{"thread/read", "thread/queue/add"}
	status, route := "idle", review.WakePostStop
	if !stopped {
		status, route = "notLoaded", review.WakeDetached
		methods = append(methods, "thread/resume")
	}
	nativeDone := serveWakeAppServer(t, codexSocket, methods, func(req codexWakeRPC) map[string]any {
		if req.Params.ThreadID != stop.SessionID {
			t.Errorf("native thread %q; want %q", req.Params.ThreadID, stop.SessionID)
		}
		switch req.Method {
		case "thread/read":
			return codexWakeThread(stop.SessionID, root, status)
		case "thread/resume":
			if req.Params.ExcludeTurns == nil || !*req.Params.ExcludeTurns {
				t.Error("cold resume requested turn history")
			}
			return codexWakeThread(stop.SessionID, root, "idle")
		}
		if req.Params.ClientMessageID == "" || len(req.Params.Input) != 1 || !strings.HasPrefix(req.Params.Input[0].Text, "# ReviewRabbit feedback\n") ||
			!strings.Contains(req.Params.Input[0].Text, "- example.txt:1 (new): "+note) {
			t.Errorf("native queue did not receive the typed verdict and exact note: %+v", req.Params)
		}
		return codexWakeAccepted(req.Params.ClientMessageID)
	})
	worker := make(chan struct{})
	go func() {
		defer close(worker)
		s.Deliver(ctx, func(ctx context.Context, session review.Session, request review.WakeRequest) review.WakeResult {
			if request.Route != route {
				t.Errorf("wake route = %q; want %q", request.Route, route)
			}
			return wakeAgent(ctx, codexSocket, session, request)
		})
	}()
	defer func() { cancel(); <-worker }()
	for {
		changed := s.Changed()
		item, err := s.Review(pending.ID)
		if err != nil || item.Status != review.Denied || !item.Detached {
			t.Fatalf("native wake changed the verdict: %+v, %v", item.Summary, err)
		}
		if item.DeliveryStatus == "delivered" {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("wake did not hand off the verdict: %s", item.DeliveryStatus)
		}
	}
	<-nativeDone
	if _, err := os.Stat(filepath.Join(root, "example.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("denied edit reached disk: %v", err)
	}
}
