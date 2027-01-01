package review

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

const draftFixtureOrigin = "http://127.0.0.1:41871"

func postDraftFixture(t *testing.T, s *Service, id, path, origin string, input any, status int) *httptest.ResponseRecorder {
	t.Helper()
	payload, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, draftFixtureOrigin+"/api/reviews/"+id+path, bytes.NewReader(payload))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Origin", origin)
	response := httptest.NewRecorder()
	s.Browser(http.NotFoundHandler(), BrowserAccess{}).ServeHTTP(response, request)
	if response.Code != status {
		t.Fatalf("%s returned %d, want %d: %s", path, response.Code, status, response.Body.String())
	}
	return response
}

func sendDraftFixture(t *testing.T, s *Service, id string, input draftNoteSend) Annotation {
	t.Helper()
	response := postDraftFixture(t, s, id, "/draft-note/send", draftFixtureOrigin, input, http.StatusOK)
	var note Annotation
	if err := json.NewDecoder(response.Body).Decode(&note); err != nil || note.ID == "" || note.SentDraftID != input.ID {
		t.Fatalf("invalid send receipt: %+v, %v", note, err)
	}
	return note
}

func TestHumanDraftsScopeAndRetention(t *testing.T) {
	s := newReviewerTestService(t, Operations{})
	owner := newTestAgent(t, s, "a")
	result := submitAsync(t.Context(), s, owner, testProposal())
	item := awaitReview(t, s, owner.ID, Pending)
	save := func(revision, id string, comment *Comment, status int) {
		t.Helper()
		postDraftFixture(t, s, item.ID, "/draft-note", draftFixtureOrigin,
			map[string]any{"revision": revision, "id": id, "comment": comment}, status)
	}
	note := Comment{Path: "one.go", Side: "new", Line: 1, Body: "Explain this change."}
	save("stale", "draft-1", &note, http.StatusConflict)
	save(item.Revision, "draft-1", &note, http.StatusOK)
	save(item.Revision, "deleted", &note, http.StatusOK)
	save(item.Revision, "deleted", nil, http.StatusOK)
	detail, err := s.Review(item.ID)
	if err != nil || !slices.Equal(humanDraftComments(detail), []Comment{note}) {
		t.Fatalf("saved drafts: %+v (%v)", detail.HumanDrafts, err)
	}
	_, err = s.Decide(t.Context(), item.ID, Decision{
		Action: "request_changes", Revision: item.Revision, Comments: []Comment{{Body: "Fix this."}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if settled := <-result; settled.err != nil || settled.verdict.Status != Denied {
		t.Fatalf("settled result: %+v", settled)
	}
	lateNote := Comment{Body: "A save from while the reviewer was finishing."}
	save(item.Revision, "draft-2", &lateNote, http.StatusOK)
	detail, err = s.Review(item.ID)
	if err != nil || !slices.Equal(humanDraftComments(detail), []Comment{note, lateNote}) {
		t.Fatalf("drafts after denial: %+v (%v)", detail.HumanDrafts, err)
	}
	consumeHumanDrafts(&detail, []Comment{note})
	if !slices.Equal(humanDraftComments(detail), []Comment{lateNote}) {
		t.Fatalf("drafts after selective consumption: %+v", detail.HumanDrafts)
	}
}

func TestSendStoredDraftDoesNotDecideOrDetachEdit(t *testing.T) {
	s := newReviewerTestService(t, Operations{Render: func(_ Session, _ Review, delivery Delivery) (string, error) {
		return delivery.Event + ": " + delivery.Comments[0].Body, nil
	}})
	owner, different := newTestAgent(t, s, "a"), newTestAgent(t, s, "b")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	proposal := testProposal()
	proposal.ReserveFeedback = true
	result := submitAsync(ctx, s, owner, proposal)
	item := awaitReview(t, s, owner.ID, Pending)
	const sendPath = "/draft-note/send"
	comment := Comment{Path: "one.go", Side: "new", Line: 1, Body: "Why this approach?"}
	save := func(id string, value Comment, status int) HumanDraftNote {
		t.Helper()
		response := postDraftFixture(t, s, item.ID, "/draft-note", draftFixtureOrigin,
			map[string]any{"id": id, "revision": item.Revision, "comment": value}, status)
		var change humanDraftChange
		if status == http.StatusOK {
			if err := json.NewDecoder(response.Body).Decode(&change); err != nil || change.Note == nil || change.Note.Version == "" || change.Sequence == 0 {
				t.Fatalf("draft has no version or sequence: %+v, %v", change, err)
			}
			return *change.Note
		}
		return HumanDraftNote{}
	}
	stale := save("selected", comment, http.StatusOK)
	sibling := save("sibling", comment, http.StatusOK)
	save("selected", Comment{Body: "Different text"}, http.StatusOK)
	current := save("selected", comment, http.StatusOK)
	request := draftNoteSend{Revision: item.Revision, ID: current.ID, Version: current.Version}
	postDraftFixture(t, s, item.ID, sendPath, "https://different.test", request, http.StatusForbidden)
	postDraftFixture(t, s, item.ID, sendPath, draftFixtureOrigin,
		draftNoteSend{Revision: "stale", ID: current.ID, Version: current.Version}, http.StatusConflict)
	staleRequest := draftNoteSend{Revision: item.Revision, ID: stale.ID, Version: stale.Version}
	postDraftFixture(t, s, item.ID, sendPath, draftFixtureOrigin, staleRequest, http.StatusConflict)
	postDraftFixture(t, s, item.ID, "/decision", draftFixtureOrigin,
		Decision{Revision: item.Revision, Action: "ask_agent", Comments: []Comment{comment}}, http.StatusBadRequest)
	postDraftFixture(t, s, item.ID, "/decision", draftFixtureOrigin,
		Decision{Revision: item.Revision, Action: "request_changes", Drafts: []HumanDraftNote{stale}}, http.StatusConflict)
	sent := sendDraftFixture(t, s, item.ID, request)
	if sent.Comment != comment || sent.DeliveryStatus != deliveryPending {
		t.Fatalf("wrong sent note: %+v", sent)
	}
	postDraftFixture(t, s, item.ID, sendPath, draftFixtureOrigin, staleRequest, http.StatusConflict)
	postDraftFixture(t, s, item.ID, "/decision", draftFixtureOrigin,
		Decision{Revision: item.Revision, Action: "request_changes", Drafts: []HumanDraftNote{sibling, current}}, http.StatusConflict)
	save("selected", comment, http.StatusConflict)
	latest, err := s.Review(item.ID)
	if err != nil || latest.Status != Pending || latest.Detached || latest.Reason != "" || latest.DeliveryStatus != "" ||
		len(latest.Annotations) != 1 || len(latest.HumanDrafts) != 1 || latest.HumanDrafts[0].ID != "sibling" {
		t.Fatalf("sending changed the hold, verdict, or sibling: %+v, %v", latest, err)
	}
	if _, err := s.ClaimFeedback(ctx, owner, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("regular claim bypassed the hold: %v", err)
	}
	s.deliverNext(ctx, func(context.Context, Session, WakeRequest) WakeResult {
		t.Error("a waiter without a native turn was used as a steer target")
		return WakeUnconfirmed
	})
	select {
	case outcome := <-result:
		t.Fatalf("edit wait ended before the verdict: %+v", outcome)
	default:
	}
	postDraftFixture(t, s, item.ID, "/decision", draftFixtureOrigin,
		Decision{Revision: item.Revision, Action: "request_changes", Comments: []Comment{{Body: "Fix the branch."}}}, http.StatusOK)
	select {
	case outcome := <-result:
		if outcome.err != nil || outcome.verdict.Status != Denied || outcome.verdict.Released || outcome.verdict.FeedbackID == "" {
			t.Fatalf("unexpected write verdict: %+v", outcome)
		}
		feedback, err := s.ClaimFeedback(ctx, owner, outcome.verdict.FeedbackID)
		if err != nil || feedback.Text != "request_changes: Fix the branch." {
			t.Fatalf("held verdict did not get its own feedback: %+v, %v", feedback, err)
		}
	case <-ctx.Done():
		t.Fatal("the verdict did not end the wait")
	}
	if replay := sendDraftFixture(t, s, item.ID, request); replay != sent {
		t.Fatalf("lost-response replay after the verdict returned another receipt: %+v", replay)
	}
	var questionID string
	if err := s.db.View(func(tx *bolt.Tx) error {
		return eachOpenDelivery(tx, func(delivery Delivery) error {
			if delivery.Event == EditQuestionEvent {
				if questionID != "" || delivery.AnnotationID != sent.ID {
					t.Errorf("duplicate or unlinked delivery: %+v", delivery)
				}
				questionID = delivery.ID
			}
			return nil
		})
	}); err != nil || questionID == "" {
		t.Fatalf("missing independent delivery: %v", err)
	}
	if _, err := s.ClaimFeedback(ctx, different, questionID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("unrelated session could claim the question: %v", err)
	}
	feedback, err := s.ClaimFeedback(ctx, owner, questionID)
	if err != nil || feedback.Text != "edit_question: Why this approach?" {
		t.Fatalf("same-session claim after the hold: %+v, %v", feedback, err)
	}
	if err := s.AckFeedback(owner, questionID, deliveryAcknowledged); err != nil {
		t.Fatal(err)
	}
	latest, err = s.Review(item.ID)
	if err != nil || latest.DeliveryStatus != deliveryClaimed || latest.Annotations[0].DeliveryStatus != deliveryAcknowledged {
		t.Fatalf("question and verdict status were not independent: %+v, %v", latest, err)
	}
}

func TestHeldQuestionFallsBackOnlyAfterConfirmedNonHandoff(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome WakeResult
	}{
		{"confirmed miss", WakeDeferred},
		{"unknown acceptance", WakeUnconfirmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newReviewerTestService(t, stopFixtureOps(renderStopFixture))
			owner := registerStopFixture(t, s, strings.Repeat("a", 32), "/project", time.Now())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			proposal := testProposal()
			proposal.NativeTurnID, proposal.ReserveFeedback = "exact-turn", true
			waiter := submitAsync(ctx, s, owner, proposal)
			item := awaitReview(t, s, owner.ID, Pending)
			note, err := s.saveHumanDraft(ctx, item.ID, item.Revision, "draft", &Comment{Body: "Explain this change."})
			if err != nil {
				t.Fatal(err)
			}
			sendDraftFixture(t, s, item.ID, draftNoteSend{ID: note.Note.ID, Version: note.Note.Version, Revision: item.Revision})
			found, _, err := s.reserveWake(ctx)
			if err != nil || found.route != WakeHeld || found.turnID != proposal.NativeTurnID || !s.wakeStillEligible(ctx, found) {
				t.Fatalf("did not reserve the held turn: %s, %q, %v", found.route, found.turnID, err)
			}
			cancel()
			select {
			case returned := <-waiter:
				if !errors.Is(returned.err, context.Canceled) || returned.verdict.Released {
					t.Fatalf("disconnected call received release: %+v", returned)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("cancelled call did not return")
			}
			s.reviewWorkers.Wait()
			latest, err := s.Review(item.ID)
			if err != nil || !latest.Detached || latest.Status != Pending {
				t.Fatalf("disconnected edit did not stay pending and detach: %+v, %v", latest.Summary, err)
			}
			if s.wakeStillEligible(t.Context(), found) {
				t.Fatal("record still authorized a steer after the waiter ended")
			}
			if _, _, err := s.recordWakeResult(t.Context(), found, tc.outcome); err != nil {
				t.Fatal(err)
			}
			next, _, err := s.reserveWake(t.Context())
			if tc.outcome == WakeDeferred {
				if err != nil || next.route != WakeDetached || next.chosen.ID != found.chosen.ID || next.turnID != "" {
					t.Fatalf("confirmed miss did not return the same record to the ordinary route: %s, %q, %v", next.route, next.chosen.ID, err)
				}
			} else if err != nil || next.chosen.ID != "" {
				t.Fatalf("replayed an ambiguous handoff: %q, %v", next.chosen.ID, err)
			}
		})
	}
}

func TestInboxDecisionConsumesOnlySubmittedDraftIDs(t *testing.T) {
	s := newReviewerTestService(t, Operations{Render: renderStopFixture})
	owner := newTestAgent(t, s, "a")
	proposal := testProposal()
	proposal.ReserveFeedback = true
	result := submitAsync(t.Context(), s, owner, proposal)
	item := awaitReview(t, s, owner.ID, Pending)
	comment := Comment{Body: "Fix the branch."}
	selected, err := s.saveHumanDraft(t.Context(), item.ID, item.Revision, "selected", &comment)
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := s.saveHumanDraft(t.Context(), item.ID, item.Revision, "sibling", &comment)
	if err != nil {
		t.Fatal(err)
	}
	legacyLocal := HumanDraftNote{ID: "tab-only", Comment: Comment{Body: "A second reason."}}
	decision := Decision{Revision: item.Revision, Action: "request_changes", Drafts: []HumanDraftNote{*selected.Note, legacyLocal}}
	postDraftFixture(t, s, item.ID, "/decision", draftFixtureOrigin, decision, http.StatusOK)
	if outcome := <-result; outcome.err != nil || outcome.verdict.Status != Denied || outcome.verdict.FeedbackID == "" {
		t.Fatalf("verdict: %+v", outcome)
	}
	postDraftFixture(t, s, item.ID, "/draft-note/send", draftFixtureOrigin,
		draftNoteSend{Revision: item.Revision, ID: selected.Note.ID, Version: selected.Note.Version}, http.StatusConflict)
	postDraftFixture(t, s, item.ID, "/decision", draftFixtureOrigin,
		Decision{Revision: item.Revision, Action: "feedback", Drafts: []HumanDraftNote{legacyLocal}}, http.StatusConflict)
	detail, err := s.Review(item.ID)
	if err != nil || detail.DraftSequence <= sibling.Sequence || !slices.Equal(detail.HumanDrafts, []HumanDraftNote{*sibling.Note}) ||
		len(detail.Annotations) != 2 || detail.Annotations[0].SentDraftID != "selected" || detail.Annotations[1].SentDraftID != "tab-only" {
		t.Fatalf("unexpected draft consumption: %+v, %v", detail, err)
	}
	verdictDeliveries := 0
	if err := s.db.View(func(tx *bolt.Tx) error {
		return eachOpenDelivery(tx, func(d Delivery) error {
			verdictDeliveries++
			if d.Event != "request_changes" || !slices.Equal(d.Comments, []Comment{comment, legacyLocal.Comment}) {
				t.Errorf("verdict included an unsubmitted note or duplicated a send: %+v", d)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if verdictDeliveries != 1 {
		t.Fatalf("expected one verdict delivery, got %d", verdictDeliveries)
	}
}
