package review

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NerdsWhoFish/ReviewRabbit/internal/prsource"
	bolt "go.etcd.io/bbolt"
)

const pullRequestFixtureURL = "https://github.com/owner/repo/pull/7"

func prFixture(head string, files ...prsource.File) prsource.Revision {
	return prsource.Revision{
		Ref: prsource.Ref{Owner: "owner", Repo: "repo", Number: 7}, RepositoryID: 123,
		Head: strings.Repeat(head, 40), MergeBase: strings.Repeat("b", 40), Files: files,
	}
}

func localPRRequest(id string) Proposal {
	return Proposal{Kind: GitHubPR, URL: pullRequestFixtureURL, RequestID: id}
}

func awaitPRDetails(t *testing.T, s *Service, id string, done func(Review) bool) Review {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		changed := s.Changed()
		item, err := s.Review(id)
		if err != nil {
			t.Fatal(err)
		}
		if done(item) {
			return item
		}
		select {
		case <-changed:
		case <-deadline:
			t.Fatal("asynchronous PR update did not appear")
		}
	}
}

func TestPRQuestionKeepsFilePending(t *testing.T) {
	file := prsource.File{Path: "review.go", Identity: "review", After: new("package review\n\nfunc run() {}\n")}
	var allowed atomic.Bool
	allowed.Store(true)
	s, err := OpenService(filepath.Join(t.TempDir(), "db"), Operations{
		AuthorizeRoot:      filepath.Abs,
		AuthorizePrivatePR: func(string, string) bool { return allowed.Load() },
		LoadPR: func(context.Context, string) (prsource.Revision, error) {
			revision := prFixture("a", file)
			revision.Private = true
			return revision, nil
		},
		Render: func(_ Session, _ Review, delivery Delivery) (string, error) {
			if delivery.Event != PRQuestionEvent || len(delivery.Comments) != 1 {
				return "", errors.New("expected one question and no prior annotations")
			}
			return delivery.Comments[0].Body, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	owner, other := newTestAgent(t, s, "a"), newTestAgent(t, s, "b")
	opened, err := s.SubmitPR(t.Context(), owner, localPRRequest("open"))
	if err != nil || len(opened.Files) != 1 {
		t.Fatalf("open: %+v, %v", opened, err)
	}
	item := opened.Files[0]
	if err := s.Annotate(owner, item.ID, item.Revision, []Comment{{Body: "Agent walkthrough"}}); err != nil {
		t.Fatal(err)
	}
	question := draftNoteSend{Revision: item.Revision, ID: "pr-question", Comment: &Comment{
		Path: file.Path, Side: "new", Line: 2, EndLine: 3, Body: "When does this run?",
	}}
	postDraftFixture(t, s, item.ID, "/draft-note/send", draftFixtureOrigin,
		draftNoteSend{Revision: item.Revision, ID: question.ID}, http.StatusBadRequest)
	sent := sendDraftFixture(t, s, item.ID, question)
	postDraftFixture(t, s, item.ID, "/decision", draftFixtureOrigin,
		Decision{Revision: item.Revision, Action: "request_changes", Drafts: []HumanDraftNote{{ID: question.ID, Comment: *question.Comment}}}, http.StatusConflict)
	asked, err := s.Review(item.ID)
	if err != nil || asked.Status != Pending || asked.Reason != "" || asked.DeliveryStatus != "" ||
		len(asked.Annotations) != 2 || asked.Annotations[1] != sent || sent.Author != "human" || sent.Comment != *question.Comment {
		t.Fatalf("question changed file disposition or lost the annotation: %+v, %v", asked, err)
	}
	allowed.Store(false)
	postDraftFixture(t, s, item.ID, "/draft-note/send", draftFixtureOrigin, question, http.StatusForbidden)
	if _, err := s.ClaimFeedback(t.Context(), owner, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("question escaped revoked PR access: %v", err)
	}
	allowed.Store(true)
	refreshed, err := s.SubmitPR(t.Context(), owner, localPRRequest("refresh"))
	if err != nil || len(refreshed.Carried) != 0 || len(refreshed.Files) != 1 || refreshed.Files[0].ID != item.ID {
		t.Fatalf("question changed persisted PR progress: %+v, %v", refreshed, err)
	}
	approved, err := s.Decide(t.Context(), item.ID, Decision{Revision: item.Revision, Action: "approve"})
	if err != nil || approved.Status != Approved {
		t.Fatalf("approve after asking: %v, %v", approved.Status, err)
	}
	if receipt := sendDraftFixture(t, s, item.ID, question); receipt != sent {
		t.Fatalf("retry after approval changed the question: %+v", receipt)
	}
	postDraftFixture(t, s, item.ID, "/draft-note/send", draftFixtureOrigin,
		draftNoteSend{Revision: item.Revision, ID: "new-after-approval", Comment: question.Comment}, http.StatusConflict)
	if _, err := s.ClaimFeedback(t.Context(), other, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("question was claimable by another agent: %v", err)
	}
	feedback, err := s.ClaimFeedback(t.Context(), owner, "")
	if err != nil || feedback.Text != question.Comment.Body {
		t.Fatalf("claim question after approval: %+v, %v", feedback, err)
	}
	if _, err := s.SubmitPR(t.Context(), other, localPRRequest("new-owner")); err != nil {
		t.Fatal(err)
	}
	postDraftFixture(t, s, item.ID, "/draft-note/send", draftFixtureOrigin, question, http.StatusConflict)
}

func TestPRSupersessionFailsOnlyConfirmedUnsentQuestions(t *testing.T) {
	for result, want := range map[WakeResult]string{WakeDeferred: deliveryFailed, WakeRetry: deliveryFailed, WakeNotified: deliveryFailed,
		WakeAccepted: deliveryAcknowledged, WakeUnconfirmed: deliveryUncertain} {
		t.Run(string(result), func(t *testing.T) {
			var source atomic.Pointer[prsource.Revision]
			file := prsource.File{Path: "review.go", Identity: "original-file", After: new("original\n")}
			source.Store(new(prFixture("c", file)))
			s := newReviewerTestService(t, Operations{
				LoadPR: func(context.Context, string) (prsource.Revision, error) { return *source.Load(), nil },
				Render: renderStopFixture,
			})
			owner := newTestAgent(t, s, "a")
			opened, err := s.SubmitPR(t.Context(), owner, localPRRequest("open"))
			if err != nil || len(opened.Files) != 1 {
				t.Fatalf("open: %+v, %v", opened, err)
			}
			item := opened.Files[0]
			send := func(id string) Annotation {
				return sendDraftFixture(t, s, item.ID, draftNoteSend{Revision: item.Revision, ID: id, Comment: &Comment{Body: "Question " + id}})
			}
			claimedNote := send("claimed")
			claimed, err := s.ClaimFeedback(t.Context(), owner, "")
			if err != nil {
				t.Fatal(err)
			}
			inFlight := send("in-flight")
			reservation, _, err := s.reserveWake(t.Context())
			if err != nil || reservation.chosen.AnnotationID != inFlight.ID {
				t.Fatalf("reservation: %+v, %v", reservation.chosen, err)
			}
			pending, claimOnly := send("pending"), send("claim-only")
			if err := s.db.Update(func(tx *bolt.Tx) error {
				return eachOpenDelivery(tx, func(d Delivery) error {
					if d.AnnotationID == claimOnly.ID {
						d.State = deliveryClaimOnly
						return saveDelivery(tx, d)
					}
					return nil
				})
			}); err != nil {
				t.Fatal(err)
			}

			refreshed, err := s.SubmitPR(t.Context(), owner, localPRRequest("same-snapshot"))
			if err != nil || len(refreshed.Files) != 1 || refreshed.Files[0].ID != item.ID || !s.wakeStillEligible(t.Context(), reservation) {
				t.Fatalf("same-snapshot refresh superseded question: %+v, %v", refreshed, err)
			}
			file.Identity, file.After = "new-file", new("replacement\n")
			source.Store(new(prFixture("d", file)))
			replacement, err := s.SubmitPR(t.Context(), owner, localPRRequest("replace"))
			if err != nil || len(replacement.Files) != 1 || replacement.Files[0].ID == item.ID || s.wakeStillEligible(t.Context(), reservation) {
				t.Fatalf("replacement did not supersede the old file: %+v, %v", replacement, err)
			}
			detail, err := s.Review(item.ID)
			if err != nil || detail.Status != Stale || len(detail.Annotations) != 4 || detail.Annotations[1].DeliveryStatus != deliveryWaking {
				t.Fatalf("replacement clobbered an in-flight wake: %+v, %v", detail, err)
			}
			if _, state, err := s.recordWakeResult(t.Context(), reservation, result); err != nil || state != want {
				t.Fatalf("superseded wake result: %q, %v", state, err)
			}
			detail, err = s.Review(item.ID)
			states := map[string]string{claimedNote.ID: deliveryClaimed, inFlight.ID: want, pending.ID: deliveryFailed, claimOnly.ID: deliveryFailed}
			if err != nil || detail.DeliveryStatus != "" {
				t.Fatalf("question changed the file verdict status: %+v, %v", detail, err)
			}
			for _, note := range detail.Annotations {
				if note.DeliveryStatus != states[note.ID] {
					t.Errorf("question %s: got %q, want %q", note.SentDraftID, note.DeliveryStatus, states[note.ID])
				}
			}
			if err := s.db.View(func(tx *bolt.Tx) error {
				if tx.Bucket(openDeliveries).Get([]byte(claimed.ID)) == nil {
					t.Error("supersession removed an outstanding claim")
				}
				return tx.Bucket(openDeliveries).ForEach(func(id, _ []byte) error {
					if string(id) != claimed.ID {
						t.Errorf("superseded question is still in the open index: %s", id)
					}
					return nil
				})
			}); err != nil {
				t.Fatal(err)
			}
			if err := s.AckFeedback(owner, claimed.ID, deliveryAcknowledged); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPRRefreshSettlesUnsentQuestionsOnCarriedVerdict(t *testing.T) {
	var source atomic.Pointer[prsource.Revision]
	file := prsource.File{Path: "review.go", Identity: "unchanged", After: new("original\n")}
	source.Store(new(prFixture("c", file)))
	s := newReviewerTestService(t, Operations{
		LoadPR: func(context.Context, string) (prsource.Revision, error) { return *source.Load(), nil },
		Render: renderStopFixture,
	})
	owner := newTestAgent(t, s, "a")
	opened, err := s.SubmitPR(t.Context(), owner, localPRRequest("open"))
	if err != nil || len(opened.Files) != 1 {
		t.Fatalf("open: %+v, %v", opened, err)
	}
	item := opened.Files[0]
	send := func(id string) Annotation {
		return sendDraftFixture(t, s, item.ID, draftNoteSend{Revision: item.Revision, ID: id, Comment: &Comment{Body: "Question " + id}})
	}
	reserve := func(note Annotation) wakeCandidate {
		t.Helper()
		wake, _, err := s.reserveWake(t.Context())
		if err != nil || wake.chosen.AnnotationID != note.ID {
			t.Fatalf("reserve %s: %+v, %v", note.SentDraftID, wake.chosen, err)
		}
		return wake
	}
	accepted := send("accepted")
	if _, _, err := s.recordWakeResult(t.Context(), reserve(accepted), WakeAccepted); err != nil {
		t.Fatal(err)
	}
	uncertain := send("uncertain")
	if _, _, err := s.recordWakeResult(t.Context(), reserve(uncertain), WakeUnconfirmed); err != nil {
		t.Fatal(err)
	}
	inFlight := send("in-flight")
	wake := reserve(inFlight)
	pending := send("pending")
	if _, err := s.Decide(t.Context(), item.ID, Decision{Revision: item.Revision, Action: "approve"}); err != nil {
		t.Fatal(err)
	}
	refresh := func(requestID string) Review {
		t.Helper()
		refreshed, err := s.SubmitPR(t.Context(), owner, localPRRequest(requestID))
		if err != nil || len(refreshed.Carried) != 1 || refreshed.Carried[0].ID != item.ID || refreshed.Carried[0].Status != Approved {
			t.Fatalf("did not carry the unchanged verdict: %+v, %v", refreshed, err)
		}
		detail, err := s.Review(item.ID)
		if err != nil || detail.Status != Approved || detail.Revision != item.Revision || detail.DeliveryStatus != deliveryPending || len(detail.Annotations) != 4 {
			t.Fatalf("refresh changed the verdict or its feedback: %+v, %v", detail, err)
		}
		return detail
	}
	checkStates := func(detail Review, waking, waiting string) {
		t.Helper()
		want := map[string]string{accepted.ID: deliveryAcknowledged, uncertain.ID: deliveryUncertain, inFlight.ID: waking, pending.ID: waiting}
		for _, note := range detail.Annotations {
			if note.DeliveryStatus != want[note.ID] {
				t.Errorf("question %s: got %q, want %q", note.SentDraftID, note.DeliveryStatus, want[note.ID])
			}
		}
	}
	checkStates(refresh("same-snapshot"), deliveryWaking, deliveryPending)
	if !s.wakeStillEligible(t.Context(), wake) {
		t.Fatal("same-snapshot refresh invalidated the existing wake")
	}
	source.Store(new(prFixture("d", file)))
	checkStates(refresh("new-snapshot"), deliveryWaking, deliveryFailed)
	if s.wakeStillEligible(t.Context(), wake) {
		t.Fatal("refresh authorized old-snapshot feedback on the carried verdict")
	}
	if _, state, err := s.recordWakeResult(t.Context(), wake, WakeRetry); err != nil || state != deliveryFailed {
		t.Fatalf("confirmed miss revived old-snapshot feedback: %q, %v", state, err)
	}
	detail, err := s.Review(item.ID)
	if err != nil {
		t.Fatal(err)
	}
	checkStates(detail, deliveryFailed, deliveryFailed)
	if err := s.db.View(func(tx *bolt.Tx) error {
		var open int
		err := tx.Bucket(openDeliveries).ForEach(func(key, _ []byte) error {
			open++
			delivery, err := get[Delivery](tx, deliveries, string(key))
			if delivery.Event != "feedback" || delivery.ReviewID != item.ID {
				t.Errorf("unexpected open delivery after refresh: %+v", delivery)
			}
			return err
		})
		if open != 1 {
			t.Errorf("expected only verdict feedback in the open index, got %d", open)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPullRequestResumeAndRecoverCheckpoint(t *testing.T) {
	base := t.TempDir()
	progress := filepath.Join(base, "github")
	fileA := prsource.File{Path: "a.go", Identity: "a", Before: new("old\n"), After: new("new\n")}
	fileB := prsource.File{Path: "b.go", Identity: "b", After: new("b\n")}
	var snapshot atomic.Pointer[prsource.Revision]
	snapshot.Store(new(prFixture("c", fileA, fileB)))
	ops := Operations{
		AuthorizeRoot: filepath.Abs, PRProgressDir: progress,
		LoadPR: func(context.Context, string) (prsource.Revision, error) { return *snapshot.Load(), nil },
		Render: func(_ Session, _ Review, delivery Delivery) (string, error) {
			if len(delivery.Comments) != 1 {
				return "", errors.New("expected local feedback only")
			}
			return delivery.Comments[0].Body, nil
		},
	}
	storePath := filepath.Join(base, "db")
	s, err := OpenService(storePath, ops)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	first, second := newTestAgent(t, s, "a"), newTestAgent(t, s, "b")
	initial, err := s.SubmitPR(t.Context(), first, localPRRequest("first"))
	if err != nil || len(initial.Files) != 2 || len(initial.Carried) != 0 {
		t.Fatalf("initial import: %+v, %v", initial, err)
	}
	retry, err := s.SubmitPR(t.Context(), first, localPRRequest("first"))
	if err != nil || len(retry.Files) != 2 || retry.Files[0].ID != initial.Files[0].ID || retry.Files[1].ID != initial.Files[1].ID {
		t.Fatalf("retry created new items: %+v, %v", retry, err)
	}
	checkpoint := filepath.Join(progress, "owner", "repo", "7.JSON")
	info, err := os.Stat(checkpoint)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("checkpoint must be private: %v", err)
	}
	if err := os.Rename(progress, progress+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(progress, []byte("checkpoint blocked"), 0600); err != nil {
		t.Fatal(err)
	}
	approved, err := s.Decide(t.Context(), initial.Files[0].ID, Decision{
		Revision: initial.Files[0].Revision, Action: "approve", Comments: []Comment{{Body: "first decision"}},
	})
	if err != nil || approved.Status != Approved {
		t.Fatalf("decision did not commit: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(progress); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenService(storePath, ops)
	if err != nil {
		t.Fatal(err)
	}
	s = reopened

	fileB.Identity, fileB.After = "b2", new("updated b\n")
	snapshot.Store(new(prFixture("d", fileA, fileB)))
	resumed, err := s.SubmitPR(t.Context(), second, localPRRequest("resume"))
	if err != nil || len(resumed.Files) != 1 || len(resumed.Carried) != 1 || resumed.Carried[0].ID != initial.Files[0].ID ||
		resumed.Files[0].ID == initial.Files[1].ID || resumed.Carried[0].Status != Approved {
		t.Fatalf("resumed import: %+v, %v", resumed, err)
	}
	data, err := os.ReadFile(checkpoint)
	var state prState
	if err != nil || json.Unmarshal(data, &state) != nil || state.Head != resumed.Head || state.Files["a.go"].Status != Approved {
		t.Fatalf("failed to recover latest checkpoint: %v", err)
	}
	history, err := s.Review(initial.Files[1].ID)
	if err != nil || history.Status != Stale || *history.Files[0].After != "b\n" {
		t.Fatalf("history changed: %+v, %v", history.Summary, err)
	}
	if _, err := s.Decide(t.Context(), history.ID, Decision{Revision: history.Revision, Action: "approve"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict for the superseded file: %v", err)
	}
	updated := resumed.Files[0]
	if _, err := s.Decide(t.Context(), updated.ID, Decision{Revision: updated.Revision, Action: "request_changes",
		Comments: []Comment{{Path: "b.go", Side: "new", Line: 1, Body: "second decision"}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, expectation := range []struct {
		session Session
		body    string
	}{{first, "first decision"}, {second, "second decision"}} {
		feedback, err := s.ClaimFeedback(t.Context(), expectation.session, "")
		if err != nil || feedback.Text != expectation.body {
			t.Fatalf("feedback reached wrong session: %+v, %v", feedback, err)
		}
	}
}

func TestPullRequestDiscussionAndToolsStayAdvisory(t *testing.T) {
	file := prsource.File{Path: "new.go", PreviousPath: "old.go", Identity: "first", Before: new("old\n"), After: new("new\n")}
	revision := prFixture("a", file)
	allowTools := make(chan struct{})
	var failDiscussion atomic.Bool
	ops := Operations{
		AuthorizeRoot: filepath.Abs,
		LoadPR:        func(context.Context, string) (prsource.Revision, error) { return revision, nil },
		LoadPRDiscussion: func(context.Context, prsource.Revision) ([]prsource.Note, error) {
			if failDiscussion.Load() {
				return nil, errors.New("discussion unavailable")
			}
			note := prsource.Note{ID: "inline", ThreadID: "thread", Author: "reviewer[bot]", Path: "old.go", Side: "old",
				Line: 1, Body: "inline discussion", URL: pullRequestFixtureURL + "#discussion_r1"}
			return []prsource.Note{
				note, note,
				{ID: "global", Author: "reviewer", Body: "general discussion"},
				{ID: "outdated", Author: "reviewer", Path: "old.go", Line: 1, Outdated: true, Body: "outdated discussion"},
			}, nil
		},
		AnalyzePR: func(ctx context.Context, _ prsource.Revision, report func(string, AdvisoryToolsResult)) {
			select {
			case <-ctx.Done():
				return
			case <-allowTools:
			}
			report("new.go", AdvisoryToolsResult{NavigationReady: true, Findings: []Finding{{Path: "new.go", Line: 1, Message: "advisory"}},
				Reason: "The configured linter could not finish."})
		},
		Render: func(_ Session, _ Review, delivery Delivery) (string, error) {
			if len(delivery.Comments) != 1 {
				return "", errors.New("imported notes escaped into feedback")
			}
			return delivery.Comments[0].Body, nil
		},
	}
	s, err := OpenService(filepath.Join(t.TempDir(), "db"), ops)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	owner := newTestAgent(t, s, "a")
	out, err := s.SubmitPR(t.Context(), owner, localPRRequest("review"))
	if err != nil || len(out.Files) != 1 || out.Files[0].Status != Pending {
		t.Fatalf("slow tools delayed the review: %+v, %v", out, err)
	}
	base := out.Files[0]
	detail := awaitPRDetails(t, s, base.ID, func(item Review) bool { return item.PullRequest.DiscussionStatus == "ready" })
	if len(detail.Annotations) != 3 || detail.Annotations[0].Username != "reviewer[bot]" ||
		detail.Annotations[0].Path != "new.go" || detail.Annotations[0].Side != "old" ||
		detail.Annotations[1].Path != "" || detail.Annotations[2].OriginalLocation != "old.go:1" {
		t.Fatalf("unexpected GitHub annotations: %+v", detail.Annotations)
	}
	if _, err := s.Decide(t.Context(), base.ID, Decision{Revision: base.Revision, Action: "approve",
		Comments: []Comment{{Body: "human feedback"}},
	}); err != nil {
		t.Fatal(err)
	}
	close(allowTools)
	detail = awaitPRDetails(t, s, base.ID, func(item Review) bool { return len(item.Findings) != 0 })
	if detail.Status != Approved || !detail.PullRequest.NavigationReady {
		t.Fatalf("analysis changed the disposition: %+v", detail.Summary)
	}
	failDiscussion.Store(true)
	if _, err := s.SubmitPR(t.Context(), owner, localPRRequest("refresh")); err != nil {
		t.Fatal(err)
	}
	detail = awaitPRDetails(t, s, base.ID, func(item Review) bool { return item.PullRequest.DiscussionStatus == "stale" })
	if len(detail.Annotations) != 4 {
		t.Fatalf("failed fetch lost annotations: %+v", detail.Annotations)
	}
	feedback, err := s.ClaimFeedback(t.Context(), owner, "")
	if err != nil || feedback.Text != "human feedback" {
		t.Fatalf("unexpected review feedback: %+v, %v", feedback, err)
	}
}

func TestPullRequestCheckpointWithConcurrentDecisionsAndImport(t *testing.T) {
	base := t.TempDir()
	progress := filepath.Join(base, "github")
	s, err := OpenService(filepath.Join(base, "db"), Operations{
		AuthorizeRoot: filepath.Abs, PRProgressDir: progress,
		LoadPR: func(context.Context, string) (prsource.Revision, error) {
			return prFixture("a",
				prsource.File{Path: "a.go", Identity: "a", After: new("a\n")},
				prsource.File{Path: "b.go", Identity: "b", After: new("b\n")},
			), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	agent := newTestAgent(t, s, "a")
	out, err := s.SubmitPR(t.Context(), agent, localPRRequest("first"))
	if err != nil || len(out.Files) != 2 {
		t.Fatalf("open PR: %+v, %v", out, err)
	}
	results := make(chan error, 3)
	for _, file := range out.Files {
		go func() {
			_, err := s.Decide(t.Context(), file.ID, Decision{Revision: file.Revision, Action: "approve"})
			results <- err
		}()
	}
	go func() {
		_, err := s.SubmitPR(t.Context(), agent, localPRRequest("refresh"))
		results <- err
	}()
	for range 3 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	data, err := os.ReadFile(filepath.Join(progress, "owner", "repo", "7.JSON"))
	var state prState
	if err != nil || json.Unmarshal(data, &state) != nil ||
		state.Files["a.go"].Status != Approved || state.Files["b.go"].Status != Approved {
		t.Fatalf("checkpoint lost a concurrent decision: %v", err)
	}
}

func TestPullRequestHistoricalReplay(t *testing.T) {
	fixture := os.Getenv("REVIEWHATCH_TEST_PR_HISTORY")
	if fixture == "" {
		t.Skip("set REVIEWHATCH_TEST_PR_HISTORY to a JSON array of two revisions of the same multi-file PR")
	}
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	var history []prsource.Revision
	if err := json.Unmarshal(raw, &history); err != nil {
		t.Fatal(err)
	}
	if len(history) != 2 || history[0].Head == history[1].Head || len(history[0].Files) < 2 {
		t.Fatal("fixture requires two different revisions and more than one file")
	}
	var current atomic.Pointer[prsource.Revision]
	current.Store(&history[0])
	base := t.TempDir()
	s, err := OpenService(filepath.Join(base, "db"), Operations{
		AuthorizeRoot: filepath.Abs, PRProgressDir: filepath.Join(base, "github"),
		LoadPR: func(context.Context, string) (prsource.Revision, error) { return *current.Load(), nil },
		Render: func(_ Session, _ Review, delivery Delivery) (string, error) {
			return delivery.Comments[0].Body, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	first, second := newTestAgent(t, s, "a"), newTestAgent(t, s, "b")
	proposal := Proposal{Kind: GitHubPR, URL: history[0].URL, RequestID: "historical"}
	previous, err := s.SubmitPR(t.Context(), first, proposal)
	if err != nil || len(previous.Files) != len(history[0].Files) {
		t.Fatalf("first revision: %+v, %v", previous, err)
	}
	for _, file := range previous.Files {
		if _, err := s.Decide(t.Context(), file.ID, Decision{Revision: file.Revision, Action: "approve",
			Comments: []Comment{{Body: "historical approval"}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	current.Store(&history[1])
	next, err := s.SubmitPR(t.Context(), second, proposal)
	if err != nil || len(next.Files) == 0 || len(next.Carried) == 0 ||
		len(next.Files)+len(next.Carried) != len(history[1].Files) {
		t.Fatalf("resumed revision: %+v, %v", next, err)
	}
	pathIdentity := make(map[string]string, len(history[0].Files))
	for _, file := range history[0].Files {
		pathIdentity[file.Path] = file.Identity
	}
	for _, carried := range next.Carried {
		for _, file := range history[1].Files {
			if file.Path == carried.Path && file.Identity != pathIdentity[file.Path] {
				t.Fatalf("carried changed file %q", carried.Path)
			}
		}
	}
	revised := next.Files[0]
	if _, err := s.Decide(t.Context(), revised.ID, Decision{Revision: revised.Revision, Action: "request_changes",
		Comments: []Comment{{Body: "feedback on the revised file"}},
	}); err != nil {
		t.Fatal(err)
	}
	feedback, err := s.ClaimFeedback(t.Context(), second, "")
	if err != nil || feedback.Text != "feedback on the revised file" {
		t.Fatalf("resumed feedback: %+v, %v", feedback, err)
	}
	t.Logf("%s moved from %.8s to %.8s: %d files to review, %d decisions carried forward",
		proposal.URL, previous.Head, next.Head, len(next.Files), len(next.Carried))
}
