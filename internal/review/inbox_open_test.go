package review

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestInboxOpensForNewBlockingEditOnlyWhenDisconnected(t *testing.T) {
	opened := make(chan struct{}, 4)
	s, err := OpenService(filepath.Join(t.TempDir(), "data"), Operations{
		DefaultMode:   NonBlocking,
		AuthorizeRoot: filepath.Abs,
		Check: func(_ context.Context, _ Session, r Review) ([]Finding, error) {
			if r.Title == "rejected" {
				return []Finding{{Blocking: true}}, nil
			}
			return nil, nil
		},
		OpenInbox: func(context.Context) error {
			opened <- struct{}{}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	agent := newTestAgent(t, s, "a")
	p := testProposal()
	if verdict, err := s.Submit(t.Context(), agent, p); err != nil || !verdict.Released {
		t.Fatalf("non-blocking edit: %+v, %v", verdict, err)
	}
	if !s.lastBrowserOpen.IsZero() {
		t.Fatal("a non-blocking edit opened the disconnected Inbox")
	}
	if err := s.SetMode(t.Context(), agent.ID, Blocking); err != nil {
		t.Fatal(err)
	}
	rejected := testProposal()
	rejected.RequestID, rejected.Title = "bad", "rejected"
	if verdict, err := s.Submit(t.Context(), agent, rejected); err != nil || verdict.Status != Denied || !s.lastBrowserOpen.IsZero() {
		t.Fatalf("rejected edit should stay quiet: %+v, %v", verdict, err)
	}
	submitBlocking := func(id string, expectOpen bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		p.RequestID = id
		done := submitAsync(ctx, s, agent, p)
		waiting := awaitReview(t, s, agent.ID, Pending)
		if expectOpen {
			select {
			case <-opened:
			case <-ctx.Done():
				t.Fatal("a new blocking edit did not open the Inbox")
			}
		}
		if _, err := s.Decide(ctx, waiting.ID, Decision{Revision: waiting.Revision, Action: "approve"}); err != nil {
			t.Fatal(err)
		}
		if result := <-done; result.err != nil || !result.verdict.Released {
			t.Fatalf("blocking edit: %+v", result)
		}
	}
	disconnectFirst := s.connectBrowser()
	disconnectLast := s.connectBrowser()
	disconnectFirst()
	submitBlocking("connected", false)
	s.mu.Lock()
	openWhileConnected := !s.lastBrowserOpen.IsZero()
	s.mu.Unlock()
	if openWhileConnected {
		t.Fatal("opened a browser with another Inbox stream connected")
	}
	disconnectLast()
	if _, err := s.Submit(t.Context(), agent, p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Submit(t.Context(), agent, Proposal{
		RequestID: "note", Kind: "markdown", Title: "Note", Markdown: "A note.",
	}); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	openWithoutEdit := !s.lastBrowserOpen.IsZero()
	s.mu.Unlock()
	if openWithoutEdit {
		t.Fatal("a replay or a note opened the Inbox")
	}
	submitBlocking("new edit", true)
	s.mu.Lock()
	first := s.lastBrowserOpen
	s.mu.Unlock()
	submitBlocking("consecutive edit", false)
	s.mu.Lock()
	reopenedDuringCooldown := s.lastBrowserOpen != first
	s.mu.Unlock()
	if reopenedDuringCooldown {
		t.Fatal("a second edit opened a browser before the first could connect")
	}
}

func TestFullChangeAutoOpenUsesCurrentSessionMode(t *testing.T) {
	opened := make(chan struct{}, 2)
	s, err := OpenService(filepath.Join(t.TempDir(), "data"), Operations{
		AuthorizeRoot: filepath.Abs,
		OpenInbox: func(context.Context) error {
			opened <- struct{}{}
			return nil
		},
		LoadLocalChange: func(context.Context, Session, string) (LocalChangeSet, error) {
			return LocalChangeSet{Base: "main", MergeBase: "base", Files: testProposal().Files}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	agent := newTestAgent(t, s, "a")
	for _, mode := range []string{NonBlocking, Blocking} {
		if err := s.SetMode(t.Context(), agent.ID, mode); err != nil {
			t.Fatal(err)
		}
		if result, err := s.SubmitLocalChange(t.Context(), agent, LocalChangeRequest{}); err != nil || result.Status != Pending {
			t.Fatalf("full change in %s: %+v, %v", mode, result, err)
		}
		if mode == NonBlocking && !s.lastBrowserOpen.IsZero() {
			t.Fatal("a required approval opened the Inbox in non-blocking mode")
		}
	}
	select {
	case <-opened:
	case <-time.After(2 * time.Second):
		t.Fatal("a full change in a blocking session did not open the Inbox")
	}
}
