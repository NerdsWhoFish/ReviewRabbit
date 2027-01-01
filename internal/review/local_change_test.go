package review

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func TestLocalChangeNeedsApprovalAndMatchingCommittedContents(t *testing.T) {
	before, after := "old\n", "new\n"
	source := LocalChangeSet{
		Base: "main", MergeBase: "base-commit",
		Files: []File{{Path: "example.go", Before: &before, After: &after}},
	}
	service, err := OpenService(filepath.Join(t.TempDir(), "data"), Operations{
		AuthorizeRoot: filepath.Abs, DefaultMode: NonBlocking,
		LoadLocalChange: func(_ context.Context, _ Session, _ string) (LocalChangeSet, error) {
			return source, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = service.Close() })
	owner := newTestAgent(t, service, "a")
	other := newTestAgent(t, service, "b")
	created, err := service.SubmitLocalChange(t.Context(), owner, LocalChangeRequest{})
	if err != nil || created.Status != Pending || !created.Current || created.ReadyToPublish {
		t.Fatalf("unexpected new review: %+v (%v)", created, err)
	}
	if _, err := service.LocalChangeStatus(t.Context(), other, created.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("unrelated session accessed the review status: %v", err)
	}
	after = "changed\n"
	approval := Decision{Revision: created.Revision, Action: "approve"}
	if _, err := service.Decide(t.Context(), created.ID, approval); !errors.Is(err, ErrLocalChangeMoved) {
		t.Fatalf("changed worktree did not prevent approval: %v", err)
	}
	after = "new\n"
	if _, err := service.Decide(t.Context(), created.ID, approval); err != nil {
		t.Fatal(err)
	}
	check := func(current, ready bool) {
		t.Helper()
		status, err := service.LocalChangeStatus(t.Context(), owner, created.ID)
		if err != nil || status.Status != Approved || status.Current != current || status.ReadyToPublish != ready {
			t.Fatalf("unexpected approval status: %+v (%v)", status, err)
		}
	}
	check(true, false)
	source.Committed = true
	check(true, true)
	after = "changed again\n"
	check(false, false)
	if err := service.ReportApply(owner, created.ID, created.Revision, true); !errors.Is(err, ErrConflict) {
		t.Fatalf("full-change review released a patch: %v", err)
	}
}

func TestLocalChangeSendsOnlyOneDraftOnTheFrozenChange(t *testing.T) {
	s := newReviewerTestService(t, Operations{
		LoadLocalChange: func(context.Context, Session, string) (LocalChangeSet, error) {
			return LocalChangeSet{Base: "main", MergeBase: "base", Committed: true, Files: testProposal().Files}, nil
		},
		Render: func(_ Session, _ Review, d Delivery) (string, error) {
			if d.Event != LocalChangeQuestionEvent || len(d.Comments) != 1 {
				return "", errors.New("expected one local change question")
			}
			return d.Comments[0].Body, nil
		},
	})
	owner := newTestAgent(t, s, "a")
	item, err := s.SubmitLocalChange(t.Context(), owner, LocalChangeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	input := draftNoteSend{Revision: item.Revision, ID: "tab-note", Comment: &Comment{Path: "one.go", Side: "new", Line: 99, Body: "What is this?"}}
	postDraftFixture(t, s, item.ID, "/draft-note/send", draftFixtureOrigin, input, http.StatusBadRequest)
	input.Comment.Line = 1
	sent := sendDraftFixture(t, s, item.ID, input)
	if sent.Comment != *input.Comment || sent.DeliveryStatus != deliveryPending {
		t.Fatalf("incorrect pinned comment: %+v", sent)
	}
	postDraftFixture(t, s, item.ID, "/decision", draftFixtureOrigin,
		Decision{Revision: item.Revision, Action: "request_changes", Drafts: []HumanDraftNote{{ID: input.ID, Comment: *input.Comment}}}, http.StatusConflict)
	input.Comment.Body = "Did you mean something else?"
	postDraftFixture(t, s, item.ID, "/draft-note/send", draftFixtureOrigin, input, http.StatusConflict)
	feedback, err := s.ClaimFeedback(t.Context(), owner, "")
	if err != nil || feedback.Text != "What is this?" {
		t.Fatalf("claim changed the question: %+v, %v", feedback, err)
	}
	if _, err := s.ClaimFeedback(t.Context(), owner, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("duplicate question: %v", err)
	}
	status, err := s.LocalChangeStatus(t.Context(), owner, item.ID)
	if err != nil || status.Status != Pending || status.ReadyToPublish {
		t.Fatalf("sending a question authorized publication: %+v, %v", status, err)
	}
}

func TestQuestionClaimAgesOutWithoutReplayAndAllowsLateAck(t *testing.T) {
	s := newReviewerTestService(t, Operations{
		LoadLocalChange: func(context.Context, Session, string) (LocalChangeSet, error) {
			return LocalChangeSet{Base: "main", MergeBase: "base", Files: testProposal().Files}, nil
		},
		Render: renderStopFixture,
	})
	owner, other := newTestAgent(t, s, "a"), newTestAgent(t, s, "b")
	item, err := s.SubmitLocalChange(t.Context(), owner, LocalChangeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	claim := func() Feedback {
		t.Helper()
		feedback, err := s.ClaimFeedback(t.Context(), owner, "")
		if err != nil {
			t.Fatal(err)
		}
		return feedback
	}
	question := draftNoteSend{Revision: item.Revision, ID: "lost-ack", Comment: &Comment{Body: "Did the hook get this?"}}
	sent := sendDraftFixture(t, s, item.ID, question)
	lostAck := claim()
	question.ID = "fresh-claim"
	sendDraftFixture(t, s, item.ID, question)
	fresh := claim()
	_, err = s.Decide(t.Context(), item.ID, Decision{Revision: item.Revision, Action: "request_changes", Comments: []Comment{{Body: "Fix the regression."}}})
	if err != nil {
		t.Fatal(err)
	}
	legacyClaim := claim()
	if err := s.db.Update(func(tx *bolt.Tx) error {
		for _, id := range []string{lostAck.ID, legacyClaim.ID} {
			d, err := get[Delivery](tx, deliveries, id)
			if err != nil {
				return err
			}
			d.ClaimedAt = time.Now().Add(-3 * time.Minute)
			if err := storeDelivery(tx, d); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	s.deliverNext(t.Context(), func(context.Context, Session, WakeRequest) WakeResult {
		t.Error("claim timed out into a wakeable delivery")
		return WakeUnconfirmed
	})
	if err := s.db.View(func(tx *bolt.Tx) error {
		for id, want := range map[string]string{lostAck.ID: deliveryUncertain, fresh.ID: deliveryClaimed, legacyClaim.ID: deliveryClaimed} {
			d, err := get[Delivery](tx, deliveries, id)
			if err != nil || d.State != want || (tx.Bucket(openDeliveries).Get([]byte(id)) != nil) != (want == deliveryClaimed) {
				t.Errorf("after sweep: %q want %q, %v", d.State, want, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimFeedback(t.Context(), owner, lostAck.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("timed-out claim replayed: %v", err)
	}
	if err := s.AckFeedback(other, lostAck.ID, deliveryAcknowledged); !errors.Is(err, ErrForbidden) {
		t.Fatalf("another session acknowledged the claim: %v", err)
	}
	if err := s.AckFeedback(owner, lostAck.ID, deliveryAcknowledged); err != nil {
		t.Fatal(err)
	}
	detail, err := s.Review(item.ID)
	if err != nil || detail.Status != Denied || detail.DeliveryStatus != deliveryClaimed || len(detail.Annotations) != 3 ||
		detail.Annotations[0].ID != sent.ID || detail.Annotations[0].DeliveryStatus != deliveryAcknowledged {
		t.Fatalf("late ack did not restore the sent card's handoff: %+v, %v", detail, err)
	}
}

func TestLocalChangeAdvisoryToolsKeepDecisionsAndAcceptFollowup(t *testing.T) {
	finish := make(chan struct{})
	service, err := OpenService(filepath.Join(t.TempDir(), "data"), Operations{
		AuthorizeRoot: filepath.Abs,
		LoadLocalChange: func(context.Context, Session, string) (LocalChangeSet, error) {
			return LocalChangeSet{Base: "main", MergeBase: "base", Committed: true, Files: testProposal().Files}, nil
		},
		AnalyzeLocalChange: func(ctx context.Context, _ Session, _ Review, report func(AdvisoryToolsResult)) {
			select {
			case <-ctx.Done():
			case <-finish:
				report(AdvisoryToolsResult{NavigationReady: true, Findings: []Finding{{Path: "one.go", Message: "advisory"}}})
			}
		},
		Navigate: func(context.Context, Session, Review, Navigation) (any, error) {
			return "frozen", nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = service.Close() })
	owner := newTestAgent(t, service, "a")
	created, err := service.SubmitLocalChange(t.Context(), owner, LocalChangeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	nav := Navigation{Revision: created.Revision, Path: "one.go", Side: "new", Action: "definition"}
	if _, err := service.Navigation(t.Context(), created.ID, nav); !errors.Is(err, ErrConflict) {
		t.Fatalf("navigation became available before snapshot capture: %v", err)
	}
	if _, err := service.Decide(t.Context(), created.ID, Decision{Revision: created.Revision, Action: "approve"}); err != nil {
		t.Fatal(err)
	}
	close(finish)
	service.reviewWorkers.Wait()
	item, err := service.Review(created.ID)
	if err != nil || item.Status != Approved || !item.LocalChange.ToolsChecked ||
		len(item.Findings) != 1 || item.Findings[0].Message != "advisory" {
		t.Fatalf("advisory tools changed the decision or lost findings: %+v (%v)", item, err)
	}
	if got, err := service.Navigation(t.Context(), created.ID, nav); err != nil || got != "frozen" {
		t.Fatalf("navigation after preparation: %v, %v", got, err)
	}
	followup := Decision{Revision: created.Revision, Action: "feedback", Comments: []Comment{{Body: "Follow-up question"}}}
	item, err = service.Decide(t.Context(), created.ID, followup)
	if err != nil || item.Status != Approved || len(item.Annotations) != 1 || item.Annotations[0].Body != "Follow-up question" {
		t.Fatalf("follow-up changed the approval or lost the comment: %+v (%v)", item, err)
	}
	current, err := service.LocalChangeStatus(t.Context(), owner, created.ID)
	if err != nil || !current.ReadyToPublish {
		t.Fatalf("follow-up invalidated the publication approval: %+v (%v)", current, err)
	}
}
