package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
)

const heldQuestionText = "Why does this change both files?"

type heldHookResult struct {
	output      string
	diagnostics string
	err         error
}

func heldQuestionBroker(t *testing.T) (config.Config, string, *review.Service) {
	t.Helper()
	cfg, root := releaseFixture(t)
	cfg.PromptsDir = filepath.Join(root, "prompts")
	if err := (prompts.Library{Dir: cfg.PromptsDir}).Seed(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(cfg.DataDir, "snapshots"), 0700); err != nil {
		t.Fatal(err)
	}
	ops, cleanup := reviewOperations(cfg)
	ops.LookupCodexTitle = nil
	t.Cleanup(cleanup)
	s, err := review.OpenService(cfg.DataDir, ops)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	serveAgent(t, cfg.Agent.Socket, s.AgentAPI().ServeHTTP)
	return cfg, root, s
}

func startHeldHook(t *testing.T, ctx context.Context, cfg config.Config, s *review.Service, event agenthook.Event) (review.Summary, <-chan heldHookResult) {
	t.Helper()
	done := make(chan heldHookResult, 1)
	go func() {
		var output, diagnostics bytes.Buffer
		err := runHook(ctx, cfg, event, &output, &diagnostics)
		done <- heldHookResult{output.String(), diagnostics.String(), err}
	}()
	for {
		changed := s.Changed()
		inbox, err := s.Inbox()
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range inbox.Reviews {
			if item.Status == review.Pending && !item.Detached {
				return item, done
			}
		}
		select {
		case <-changed:
		case result := <-done:
			t.Fatalf("hook returned before reaching the review: %+v", result)
		case <-ctx.Done():
			t.Fatal("hook did not reach the review")
		}
	}
}

func postHeldDraft(t *testing.T, s *review.Service, item review.Summary, endpoint string, input, output any) {
	t.Helper()
	data, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "http://localhost/api/reviews/"+item.ID+endpoint, bytes.NewReader(data))
	req.Header.Set("Origin", "http://localhost")
	res := httptest.NewRecorder()
	s.Browser(http.NotFoundHandler(), review.BrowserAccess{}).ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("%s returned %d: %s", endpoint, res.Code, res.Body)
	}
	if err := json.NewDecoder(res.Body).Decode(output); err != nil {
		t.Fatal(err)
	}
}

func sendHeldQuestion(t *testing.T, s *review.Service, item review.Summary) {
	t.Helper()
	var saved struct{ Note review.HumanDraftNote }
	postHeldDraft(t, s, item, "/draft-note", map[string]any{"id": "held-question", "revision": item.Revision,
		"comment": review.Comment{Path: "a.txt", Side: "new", Line: 1, Body: heldQuestionText}}, &saved)
	var receipt review.Annotation
	postHeldDraft(t, s, item, "/draft-note/send", map[string]string{"id": saved.Note.ID, "revision": item.Revision, "version": saved.Note.Version}, &receipt)
	if receipt.SentDraftID != saved.Note.ID || receipt.Body != heldQuestionText {
		t.Fatalf("invalid receipt: %+v", receipt)
	}
}

func TestCodexHeldSteerDoesNotWriteAfterDeadline(t *testing.T) {
	root := chdirTemp(t)
	session := review.Session{Agent: "codex", NativeID: "held-thread", Root: root}
	const socket = "sockets/held.sock"
	done := serveWakeAppServer(t, socket, []string{"thread/read"}, func(codexWakeRPC) map[string]any {
		return codexWakeThread(session.NativeID, root, "active")
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := wakeAgent(ctx, socket, session, review.WakeRequest{
		Route: review.WakeHeld, HeldTurnID: "held-turn", Feedback: review.Feedback{ID: "question", Text: heldQuestionText},
		CanSend: func() bool {
			cancel() // The deadline context ends while the broker rechecks eligibility.
			return true
		},
	})
	if result != review.WakeRetry {
		t.Fatalf("canceled before steer: got %s, want a safe retry", result)
	}
	<-done
}

func assertEditStillHeld(t *testing.T, s *review.Service, id, root string, hook <-chan heldHookResult) {
	t.Helper()
	item, err := s.Review(id)
	if err != nil || item.Status != review.Pending || item.Detached || item.DeliveryStatus != "" {
		t.Fatalf("question changed the write disposition: %+v, %v", item.Summary, err)
	}
	select {
	case result := <-hook:
		t.Fatalf("hook returned before an explicit verdict: %+v", result)
	default:
	}
	if body, err := os.ReadFile(filepath.Join(root, "a.txt")); err != nil || string(body) != "old a\n" {
		t.Fatalf("held edit reached disk: %q, %v", body, err)
	}
}

func finishHeldHook(t *testing.T, ctx context.Context, result <-chan heldHookResult) heldHookResult {
	t.Helper()
	select {
	case outcome := <-result:
		return outcome
	case <-ctx.Done():
		t.Fatal("held hook did not return")
		return heldHookResult{}
	}
}

func TestCodexHeldQuestionUsesOnlyTheOriginalToolTurn(t *testing.T) {
	for _, tc := range []struct {
		name, status string
		want         review.WakeResult
	}{
		{"accepted", "active", review.WakeAccepted},
		{"no active turn", "idle", review.WakeDeferred},
		{"lost reply", "active", review.WakeUnconfirmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, root, s := heldQuestionBroker(t)
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			waitCtx, abandon := context.WithCancel(ctx)
			defer abandon()
			event := codexEdit(t, root, agenthook.PreToolUse, twoFilePatch)
			event.SessionID, event.TurnID = "original-thread", "tool-call-turn"
			item, hook := startHeldHook(t, waitCtx, cfg, s, event)
			sendHeldQuestion(t, s, item)
			const socket = "sockets/codex.sock"
			methods := []string{"thread/read"}
			if tc.status == "active" {
				methods = append(methods, "turn/steer")
			}
			native := serveWakeAppServer(t, socket, methods, func(req codexWakeRPC) map[string]any {
				if req.Params.ThreadID != event.SessionID {
					t.Errorf("wrong native thread: %q", req.Params.ThreadID)
				}
				if req.Method == "thread/read" {
					return codexWakeThread(event.SessionID, root, tc.status)
				}
				if req.Params.ExpectedTurnID != event.TurnID || req.Params.ClientMessageID == "" || len(req.Params.Input) != 1 ||
					!strings.Contains(req.Params.Input[0].Text, "- a.txt:1 (new): "+heldQuestionText) {
					t.Errorf("steer did not include the held turn and actual question: %+v", req.Params)
				}
				if tc.want == review.WakeUnconfirmed {
					return nil
				}
				return map[string]any{"result": map[string]string{"turnId": event.TurnID}}
			})
			wakeCtx, stop := context.WithCancel(ctx)
			worker := make(chan struct{})
			go func() {
				defer close(worker)
				s.Deliver(wakeCtx, func(ctx context.Context, owner review.Session, request review.WakeRequest) review.WakeResult {
					if request.Route != review.WakeHeld || request.HeldTurnID != event.TurnID {
						t.Errorf("unexpected route: %s %q", request.Route, request.HeldTurnID)
					}
					result := wakeAgent(ctx, socket, owner, request)
					if result != tc.want {
						t.Errorf("wake = %q, want %q", result, tc.want)
					}
					stop()
					return result
				})
			}()
			defer func() { stop(); <-worker }()
			<-worker
			select {
			case <-native:
			case <-ctx.Done():
				t.Fatal("app server did not receive its expected calls")
			}
			assertEditStillHeld(t, s, item.ID, root, hook)
			latest, err := s.Review(item.ID)
			wantState := map[review.WakeResult]string{review.WakeAccepted: "delivered", review.WakeDeferred: "pending", review.WakeUnconfirmed: "uncertain"}[tc.want]
			if err != nil || len(latest.Annotations) != 1 || latest.Annotations[0].DeliveryStatus != wantState {
				t.Fatalf("wrong question handoff status: %+v, %v", latest.Annotations, err)
			}
			decision := review.Decision{Revision: item.Revision, Action: "approve"}
			if tc.want == review.WakeDeferred {
				decision.Action, decision.Comments = "request_changes", []review.Comment{{Body: "Keep both files unchanged."}}
			}
			if tc.want == review.WakeUnconfirmed {
				abandon()
				finishHeldHook(t, ctx, hook)
				deadline := time.After(2 * time.Second)
				for {
					changed := s.Changed()
					detail, err := s.Review(item.ID)
					if err != nil {
						t.Fatal(err)
					}
					if detail.Detached {
						break
					}
					select {
					case <-changed:
					case <-deadline:
						t.Fatal("closed hook did not detach")
					}
				}
			}
			decided, err := s.Decide(ctx, item.ID, decision)
			if err != nil {
				t.Fatal(err)
			}
			switch tc.want {
			case review.WakeAccepted:
				result := finishHeldHook(t, ctx, hook)
				if decided.Status != review.Released || result.err != nil || result.output != "{}\n" || result.diagnostics != "" {
					t.Fatalf("explicit approval did not release the hook: %+v, %+v", decided.Summary, result)
				}
			case review.WakeDeferred:
				result := finishHeldHook(t, ctx, hook)
				if decided.Status != review.Denied || result.err != nil || !strings.Contains(result.output, `"permissionDecision":"deny"`) ||
					!strings.Contains(result.output, decision.Comments[0].Body) || strings.Contains(result.output, heldQuestionText) {
					t.Fatalf("denied hook did not get just the verdict feedback: %+v, %+v", decided.Summary, result)
				}
			case review.WakeUnconfirmed:
				if decided.Status != review.Approved || !decided.Detached || decided.Annotations[0].DeliveryStatus != "uncertain" {
					t.Fatalf("late approval released a closed call or replayed an uncertain handoff: %+v", decided)
				}
				if _, err := os.Stat(filepath.Join(cfg.DataDir, "released", event.EditKey())); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("closed hook left a release receipt: %v", err)
				}
			}
		})
	}
}

func TestClaudeRewakeClaimsAnIndependentQuestionFromAHeldEdit(t *testing.T) {
	cfg, root, s := heldQuestionBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	event := agenthook.Event{Host: agenthook.Claude, Name: agenthook.PreToolUse, SessionID: "original-claude-session", CWD: root,
		ToolName: "Write", ToolUseID: "original-tool", ToolInput: json.RawMessage(`{"file_path":"a.txt","content":"new a\n"}`)}
	item, hook := startHeldHook(t, ctx, cfg, s, event)
	sendHeldQuestion(t, s, item)
	var output bytes.Buffer
	event.Name = agenthook.Stop
	err := waitClaudeFeedback(ctx, cfg, event, &output)
	if exit, ok := errors.AsType[interface {
		error
		ExitCode() int
	}](err); !ok || exit.ExitCode() != 2 || !strings.Contains(output.String(), "- a.txt:1 (new): "+heldQuestionText) {
		t.Fatalf("listener did not emit the question: %q, %v", &output, err)
	}
	assertEditStillHeld(t, s, item.ID, root, hook)
	latest, err := s.Review(item.ID)
	if err != nil || len(latest.Annotations) != 1 || latest.Annotations[0].DeliveryStatus != "delivered" {
		t.Fatalf("rewake did not acknowledge the question: %+v, %v", latest.Annotations, err)
	}
	if _, err := s.Decide(ctx, item.ID, review.Decision{Revision: item.Revision, Action: "approve"}); err != nil {
		t.Fatal(err)
	}
	if outcome := finishHeldHook(t, ctx, hook); outcome.err != nil || outcome.output != "{}\n" || outcome.diagnostics != "" {
		t.Fatalf("approval did not release the hook: %+v", outcome)
	}
}
