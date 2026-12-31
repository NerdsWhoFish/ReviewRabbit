package review

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/NerdsWhoFish/ReviewRabbit/internal/telemetry"
	logpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestReviewWorkflowExportsSanitizedTrace(t *testing.T) {
	var mu sync.Mutex
	var batches, logBatches [][]byte
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if bytes.Contains(body, []byte("private-fixture")) {
			t.Error("private fixture data reached OTLP")
		}
		mu.Lock()
		switch r.URL.Path {
		case "/v1/traces":
			batches = append(batches, body)
		case "/v1/logs":
			logBatches = append(logBatches, body)
		}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()
	diag, err := telemetry.New(t.Context(), slog.New(slog.DiscardHandler), collector.URL)
	if err != nil {
		t.Fatal(err)
	}
	var s *Service
	s, err = OpenService(filepath.Join(t.TempDir(), "data"), Operations{
		AuthorizeRoot: filepath.Abs, Tracer: diag.Tracer(), Logger: diag.Logger(),
		AuthenticateNative: func(Session) bool { return true },
		Check: func(_ context.Context, _ Session, item Review) ([]Finding, error) {
			if item.Title != "private-fixture" {
				return nil, nil
			}
			return []Finding{{Linter: "fixture", Blocking: true, Message: "private-fixture"}}, nil
		},
		ReviewerProfiles: func(string) []ReviewerProfile {
			return []ReviewerProfile{{Name: "private-fixture", Harness: "codex", Prompt: "private-fixture"}}
		},
		RunReviewerTurn: func(ctx context.Context, turn ReviewerTurn) error {
			return s.submitReviewerVerdict(ctx, turn.Token, ReviewerVerdictInput{
				AssignmentID: turn.AssignmentID, Decision: Denied, Reason: "private-fixture",
			})
		},
		Render: func(Session, Review, Delivery) (string, error) { return "private-fixture", nil },
		LookupCodexTitle: func(context.Context, Session) (string, error) {
			return "", errors.New("private-fixture socket failure")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	token := strings.Repeat("b", 32)
	registration := Registration{
		Agent: "codex", Name: "Fallback", Root: "/private-fixture/root", NativeID: "private-fixture-native-id",
		Capabilities: []string{"wake"},
	}
	if _, err := s.Register(token, registration); err != nil {
		t.Fatal(err)
	}
	agentAPI := diag.AgentHandler(s.AgentAPI())
	session, err := s.Agent(token)
	if err != nil {
		t.Fatal(err)
	}
	s.refreshNativeTitle(t.Context(), session)
	stored, err := s.Agent(token)
	if err != nil || stored.displayName() != "Fallback" {
		t.Fatal("title lookup failure changed the fallback")
	}
	title := "private-fixture native title"
	registration.NativeTitle = &title
	if _, err := s.Register(token, registration); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/agent/v1/session/name", strings.NewReader(`{"name":"private-fixture explicit name"}`))
	req.Header.Set("Authorization", "Bearer "+token)
	rename := httptest.NewRecorder()
	agentAPI.ServeHTTP(rename, req)
	if rename.Code != http.StatusOK {
		t.Fatalf("rename status %d", rename.Code)
	}
	descriptionRequest := httptest.NewRequest(http.MethodPost, "/agent/v1/session/description", strings.NewReader(`{"description":"private-fixture current work"}`))
	descriptionRequest.Header.Set("Authorization", "Bearer "+token)
	described := httptest.NewRecorder()
	agentAPI.ServeHTTP(described, descriptionRequest)
	if described.Code != http.StatusOK {
		t.Fatalf("describe status %d", described.Code)
	}
	modeRequest := httptest.NewRequest(http.MethodPost, "/agent/v1/session/mode", strings.NewReader(`{"mode":"non-blocking"}`))
	modeRequest.Header.Set("Authorization", "Bearer "+token)
	mode := httptest.NewRecorder()
	agentAPI.ServeHTTP(mode, modeRequest)
	if mode.Code != http.StatusOK {
		t.Fatalf("mode status %d", mode.Code)
	}
	closeRequest := httptest.NewRequest(http.MethodPost, "http://localhost/api/sessions/"+session.ID+"/close", strings.NewReader("{}"))
	closeRequest.Header.Set("Origin", "http://localhost")
	closed := httptest.NewRecorder()
	diag.Handler(s.Browser(http.NotFoundHandler(), BrowserAccess{})).ServeHTTP(closed, closeRequest)
	if closed.Code != http.StatusOK {
		t.Fatalf("close status %d", closed.Code)
	}
	endRequest := httptest.NewRequest(http.MethodPost, "/agent/v1/session/end", strings.NewReader("{}"))
	endRequest.Header.Set("Authorization", "Bearer "+token)
	ended := httptest.NewRecorder()
	agentAPI.ServeHTTP(ended, endRequest)
	if ended.Code != http.StatusOK {
		t.Fatalf("session end status %d", ended.Code)
	}
	startRequest := httptest.NewRequest(http.MethodPost, "/agent/v1/session/start", strings.NewReader("{}"))
	startRequest.Header.Set("Authorization", "Bearer "+token)
	started := httptest.NewRecorder()
	agentAPI.ServeHTTP(started, startRequest)
	if started.Code != http.StatusOK {
		t.Fatalf("session start status %d", started.Code)
	}
	if err := s.CloseSession(t.Context(), session.ID); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/agent/v1/reviews?private-fixture", strings.NewReader(
		`{"requestId":"r","title":"private-fixture","subagent":"private-fixture subagent","kind":"edit","files":[{"path":"private-fixture.txt","after":"private-fixture"}]}`))
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("traceparent", "00-11111111111111111111111111111111-2222222222222222-01")
	response := httptest.NewRecorder()
	agentAPI.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("submit: %d %s", response.Code, response.Body)
	}
	var deliveredTo string
	s.deliverNext(t.Context(), func(_ context.Context, recipient Session, _ WakeRequest) WakeResult {
		deliveredTo = recipient.ID
		return WakeAccepted
	})
	if deliveredTo != session.ID {
		t.Fatal("title lookup failure prevented feedback delivery")
	}
	at := time.Now()
	postNativeFixture(t, s, "sessions", token, at, registration, http.StatusOK)
	markStopFixture(t, s, token, at, http.StatusOK)
	planRequest := httptest.NewRequest(http.MethodPost, "/agent/v1/reviews", strings.NewReader(`{"requestId":"plan","kind":"markdown","title":"private-fixture","markdown":"# Plan"}`))
	planRequest.Header.Set("Authorization", "Bearer "+token)
	planRequest.Header.Set("traceparent", request.Header.Get("traceparent"))
	planResponse := httptest.NewRecorder()
	agentAPI.ServeHTTP(planResponse, planRequest)
	var plan Verdict
	if err := json.NewDecoder(planResponse.Body).Decode(&plan); err != nil || planResponse.Code != http.StatusOK {
		t.Fatalf("plan intake: %d, %v", planResponse.Code, err)
	}
	var wakeIDs []string
	for _, outcome := range []WakeResult{WakeRetry, WakeUnconfirmed} {
		if _, err := s.Decide(t.Context(), plan.ID, Decision{Revision: plan.Revision, Action: "feedback", Comments: []Comment{{Body: "private-fixture note"}}}); err != nil {
			t.Fatal(err)
		}
		s.deliverNext(t.Context(), func(_ context.Context, _ Session, request WakeRequest) WakeResult {
			wakeIDs = append(wakeIDs, request.ID)
			if request.Route != WakePostStop || !request.CanSend() {
				t.Errorf("post-Stop feedback did not reserve the expected route: %s", request.Route)
			}
			return outcome
		})
		if outcome == WakeRetry {
			feedback, err := s.ClaimFeedback(t.Context(), session, "")
			if err != nil {
				t.Fatal(err)
			}
			if err := s.AckFeedback(session, feedback.ID, deliveryAcknowledged); err != nil {
				t.Fatal(err)
			}
		}
	}
	s.deliverNext(t.Context(), func(context.Context, Session, WakeRequest) WakeResult {
		t.Fatal("an empty scan attempted a wake")
		return WakeFailed
	})
	if err := s.SetMode(t.Context(), session.ID, Blocking); err != nil {
		t.Fatal(err)
	}
	postNativeFixture(t, s, "sessions", token, time.Now(), registration, http.StatusOK)
	held := testProposal()
	held.RequestID, held.NativeTurnID, held.ReserveFeedback = "held-edit", "private-fixture-turn", true
	heldJSON, err := json.Marshal(held)
	if err != nil {
		t.Fatal(err)
	}
	heldContext, endHeld := context.WithCancel(t.Context())
	defer endHeld()
	heldRequest := httptest.NewRequest(http.MethodPost, "/agent/v1/reviews", bytes.NewReader(heldJSON)).WithContext(heldContext)
	heldRequest.Header = planRequest.Header.Clone()
	heldDone := make(chan struct{})
	go func() {
		defer close(heldDone)
		agentAPI.ServeHTTP(httptest.NewRecorder(), heldRequest)
	}()
	pending := awaitReview(t, s, session.ID, Pending)
	note, err := s.saveHumanDraft(t.Context(), pending.ID, pending.Revision, "private-fixture-draft", &Comment{Body: "private-fixture question"})
	if err != nil {
		t.Fatal(err)
	}
	sendInput, err := json.Marshal(draftNoteSend{Revision: pending.Revision, ID: note.Note.ID, Version: note.Note.Version})
	if err != nil {
		t.Fatal(err)
	}
	sendRequest := httptest.NewRequest(http.MethodPost, "http://localhost/api/reviews/"+pending.ID+"/draft-note/send", bytes.NewReader(sendInput))
	sendRequest.Header.Set("Origin", "http://localhost")
	sendResponse := httptest.NewRecorder()
	diag.Handler(s.Browser(http.NotFoundHandler(), BrowserAccess{})).ServeHTTP(sendResponse, sendRequest)
	if sendResponse.Code != http.StatusOK {
		t.Fatalf("draft send: %d %s", sendResponse.Code, sendResponse.Body)
	}
	s.deliverNext(t.Context(), func(_ context.Context, _ Session, request WakeRequest) WakeResult {
		wakeIDs = append(wakeIDs, request.ID)
		if request.Route != WakeHeld || request.HeldTurnID != held.NativeTurnID || !request.CanSend() {
			t.Errorf("unexpected question wake route %s", request.Route)
		}
		return WakeAccepted
	})
	endHeld()
	<-heldDone
	if err := s.SetMode(t.Context(), session.ID, NonBlocking); err != nil {
		t.Fatal(err)
	}
	if err := s.setReviewerSelection(t.Context(), session.ID, reviewerSelection{Name: "private-fixture", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	editJSON, err := json.Marshal(testProposal())
	if err != nil {
		t.Fatal(err)
	}
	editRequest := httptest.NewRequest(http.MethodPost, "/agent/v1/reviews", bytes.NewReader(editJSON))
	editRequest.Header.Set("Authorization", "Bearer "+token)
	editRequest.Header.Set("traceparent", request.Header.Get("traceparent"))
	editResponse := httptest.NewRecorder()
	agentAPI.ServeHTTP(editResponse, editRequest)
	var edit Verdict
	err = json.NewDecoder(editResponse.Body).Decode(&edit)
	if editResponse.Code != http.StatusOK || err != nil || edit.Released || edit.Status != Denied {
		t.Fatalf("non-blocking edit did not return the AI denial: %d, %+v, %v", editResponse.Code, edit, err)
	}
	item := waitForReviewerResults(t, s, edit.ID)
	if item.AgentReviews[0].Status != Denied {
		t.Fatalf("reviewer verdict did not settle: %+v", item.AgentReviews)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := diag.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	found := make(map[string]bool)
	wakeSpans := make(map[string][]byte)
	var reopened, lintRejected, attributed bool
	for _, body := range batches {
		if bytes.Contains(body, []byte(session.ID)) || bytes.Contains(body, []byte(item.AgentReviews[0].ID)) {
			t.Error("session or assignment record ID reached OTLP")
		}
		for _, id := range wakeIDs {
			if bytes.Contains(body, []byte(id)) {
				t.Error("delivery ID reached OTLP traces")
			}
		}
		result := &tracepb.ExportTraceServiceRequest{}
		if err := proto.Unmarshal(body, result); err != nil {
			t.Fatal(err)
		}
		for _, resource := range result.ResourceSpans {
			for _, scope := range resource.ScopeSpans {
				for _, span := range scope.Spans {
					found[span.Name] = true
					attrs := make(map[string]string)
					for _, field := range span.Attributes {
						attrs[field.Key] = field.Value.GetStringValue()
						reopened = reopened || span.Name == "review.intake" &&
							field.Key == "reviewhatch.session_reopened" && field.Value.GetBoolValue()
						attributed = attributed || span.Name == "review.intake" &&
							field.Key == "reviewhatch.subagent_attributed" && field.Value.GetBoolValue()
						lintRejected = lintRejected || span.Name == "review.lint" &&
							field.Key == "reviewhatch.outcome" && field.Value.GetStringValue() == "rejected"
					}
					if span.Name == "review.feedback.wake" {
						outcome := attrs["reviewhatch.wake.outcome"]
						if outcome == "safe_miss" || outcome == "unconfirmed" {
							if attrs["reviewhatch.wake.host"] != "codex" || attrs["reviewhatch.wake.route"] != "post_stop" {
								t.Errorf("unexpected wake attributes: %v", attrs)
							}
						}
						if outcome == "accepted" && attrs["reviewhatch.wake.route"] == "held_question" {
							if attrs["reviewhatch.wake.host"] != "codex" || attrs["reviewhatch.wake.state"] != "delivered" {
								t.Errorf("unexpected held question wake attributes: %v", attrs)
							}
							outcome = "held_accepted"
						}
						wakeSpans[outcome] = span.TraceId
					}
					if span.Name == "review.intake" || span.Name == "review.lint" {
						if !bytes.Equal(span.TraceId, bytes.Repeat([]byte{0x11}, 16)) {
							t.Errorf("review span %s lost the incoming trace context", span.Name)
						}
					}
				}
			}
		}
	}
	for _, outcome := range []string{"no_reservation", "safe_miss", "unconfirmed", "held_accepted"} {
		if len(wakeSpans[outcome]) == 0 {
			t.Errorf("missing wake outcome %s", outcome)
		}
	}
	correlated := make(map[string]bool)
	for _, body := range logBatches {
		for _, id := range append(wakeIDs, session.ID) {
			if bytes.Contains(body, []byte(id)) {
				t.Error("delivery or session ID reached OTLP logs")
			}
		}
		result := &logpb.ExportLogsServiceRequest{}
		if err := proto.Unmarshal(body, result); err != nil {
			t.Fatal(err)
		}
		for _, resource := range result.ResourceLogs {
			for _, scope := range resource.ScopeLogs {
				for _, record := range scope.LogRecords {
					var outcome, route string
					for _, attr := range record.Attributes {
						switch attr.Key {
						case "reviewhatch.wake.outcome":
							outcome = attr.Value.GetStringValue()
						case "reviewhatch.wake.route":
							route = attr.Value.GetStringValue()
						}
					}
					if outcome == "accepted" && route == "held_question" {
						outcome = "held_accepted"
					}
					if outcome != "" {
						correlated[outcome] = len(record.TraceId) > 0 && bytes.Equal(record.TraceId, wakeSpans[outcome])
					}
				}
			}
		}
	}
	if !correlated["safe_miss"] || !correlated["unconfirmed"] || !correlated["held_accepted"] {
		t.Errorf("missing wake trace/log correlation: %v", correlated)
	}
	for _, name := range []string{
		"POST /agent/v1/reviews", "review.intake", "review.lint", "review.storage.write", "review.feedback.wake",
		"POST /agent/v1/session/name", "review.session.name", "review.session.lookup_title", "review.session.report_title",
		"POST /agent/v1/session/description", "review.session.description",
		"POST /agent/v1/session/mode", "review.session.mode",
		"POST /agent/v1/session/start", "review.session.start",
		"POST /api/sessions/{id}/close", "POST /agent/v1/session/end", "review.session.close",
		"POST /api/reviews/{id}/draft-note/send", "review.human_draft.send",
		"review.agent_review.selection", "review.agent_review.assignment", "review.agent_review.turn", "review.agent_review.verdict",
	} {
		if !found[name] {
			t.Errorf("missing span %s", name)
		}
	}
	if !reopened || !lintRejected || !attributed {
		t.Errorf("missing behavioral attributes: reopened=%t lintRejected=%t attributed=%t", reopened, lintRejected, attributed)
	}
}
