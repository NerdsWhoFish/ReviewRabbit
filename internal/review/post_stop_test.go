package review

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

const stopNote = "Handle the empty input before writing."

func stopFixtureOps(render func(Session, Review, Delivery) (string, error)) Operations {
	return Operations{AuthorizeRoot: filepath.Abs, AuthenticateNative: func(Session) bool { return true }, Render: render}
}

func renderStopFixture(_ Session, _ Review, d Delivery) (string, error) {
	if d.Event == "wake" {
		return "wake: " + d.Rendered, nil
	}
	return d.Comments[0].Body, nil
}

func postNativeFixture(t *testing.T, s *Service, path, token string, at time.Time, payload any, want int) {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/agent/v1/"+path, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	if !at.IsZero() {
		req.Header.Set(NativeActivityHeader, at.Format(time.RFC3339Nano))
	}
	res := httptest.NewRecorder()
	s.AgentAPI().ServeHTTP(res, req)
	if res.Code != want {
		t.Fatalf("%s: HTTP %d %s, want %d", path, res.Code, res.Body, want)
	}
}

func registerStopFixture(t *testing.T, s *Service, token, root string, at time.Time) Session {
	t.Helper()
	postNativeFixture(t, s, "sessions", token, at, Registration{
		Agent: "codex", Name: "Original chat", NativeID: "original-thread", Root: root, Capabilities: []string{"wake"},
	}, http.StatusOK)
	session, err := s.Agent(token)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func markStopFixture(t *testing.T, s *Service, token string, at time.Time, want int) {
	t.Helper()
	postNativeFixture(t, s, "session/stop", token, time.Time{}, map[string]time.Time{"activityAt": at}, want)
}

func denyStoppedEdit(t *testing.T, s *Service, owner Session) Review {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiting := submitAsync(ctx, s, owner, testProposal())
	pending := awaitReview(t, s, owner.ID, Pending)
	cancel()
	if result := <-waiting; !errors.Is(result.err, context.Canceled) || result.verdict.Released {
		t.Fatalf("detached hook got a write release: %+v", result)
	}
	denied, err := s.Decide(t.Context(), pending.ID, Decision{
		Action: "request_changes", Revision: pending.Revision,
		Comments: []Comment{{Path: "two.go", Side: "new", Line: 1, Body: stopNote}},
	})
	if err != nil || denied.Status != Denied || !denied.Detached || denied.DeliveryStatus != deliveryPending {
		t.Fatalf("did not save the verdict and feedback together: %+v, %v", denied.Summary, err)
	}
	return denied
}

func TestPostStopClaimAndWakeShareOneReservation(t *testing.T) {
	for _, claimWins := range []bool{true, false} {
		name := "wake wins"
		if claimWins {
			name = "Stop claim wins"
		}
		t.Run(name, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			pause := func() {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			s, err := OpenService(filepath.Join(t.TempDir(), "data"), stopFixtureOps(func(owner Session, r Review, d Delivery) (string, error) {
				if claimWins && d.Event == "wake" {
					pause()
				}
				return renderStopFixture(owner, r, d)
			}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			at, token := time.Now(), strings.Repeat("a", 32)
			owner := registerStopFixture(t, s, token, "/project", at)
			markStopFixture(t, s, token, at, http.StatusOK)
			denied := denyStoppedEdit(t, s, owner)
			done := make(chan struct{})
			go func() {
				defer close(done)
				s.deliverNext(ctx, func(_ context.Context, recipient Session, request WakeRequest) WakeResult {
					if claimWins || recipient.ID != owner.ID || request.Route != WakePostStop || request.Text != "wake: "+stopNote || !request.CanSend() {
						t.Errorf("unexpected native handoff: route %s, body %q, owner %t", request.Route, request.Text, recipient.ID == owner.ID)
					}
					if !claimWins {
						pause()
					}
					return WakeAccepted
				})
			}()
			defer func() { unblock(); <-done }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("wake did not reach arbitration point")
			}
			feedback, err := s.ClaimFeedback(ctx, owner, "")
			if claimWins {
				if err != nil || feedback.Text != stopNote {
					t.Fatalf("Stop claim: %+v, %v", feedback, err)
				}
				if err := s.AckFeedback(owner, feedback.ID, deliveryAcknowledged); err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, ErrNotFound) {
				t.Fatalf("Stop claimed an in-flight wake: %+v, %v", feedback, err)
			}
			unblock()
			<-done
			current, err := s.Review(denied.ID)
			if err != nil || current.Status != Denied || current.DeliveryStatus != deliveryAcknowledged {
				t.Fatalf("handoff changed or lost the denial: %+v, %v", current.Summary, err)
			}
			if _, err := s.ClaimFeedback(ctx, owner, ""); !errors.Is(err, ErrNotFound) {
				t.Fatalf("handed off feedback was still claimable: %v", err)
			}
		})
	}
}

func TestPostStopWakeFallbackSurvivesRestartWithoutReplay(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		name := "safe misses preserve original claim"
		if interrupted {
			name = "interrupted reservation is unconfirmed"
		}
		t.Run(name, func(t *testing.T) {
			data := filepath.Join(t.TempDir(), "data")
			ops := stopFixtureOps(renderStopFixture)
			s, err := OpenService(data, ops)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			at, token := time.Now(), strings.Repeat("a", 32)
			owner := registerStopFixture(t, s, token, "/project", at)
			markStopFixture(t, s, token, at, http.StatusOK)
			denied := denyStoppedEdit(t, s, owner)
			var id string
			if interrupted {
				found, _, err := s.reserveWake(t.Context())
				if err != nil || found.chosen.State != deliveryWaking {
					t.Fatalf("wake reservation: %+v, %v", found.chosen, err)
				}
				id = found.chosen.ID
			} else {
				for range 6 {
					if err := s.db.Update(func(tx *bolt.Tx) error {
						return eachOpenDelivery(tx, func(d Delivery) error {
							d.ClaimedAt = time.Time{}
							id = d.ID
							return storeDelivery(tx, d)
						})
					}); err != nil {
						t.Fatal(err)
					}
					s.deliverNext(t.Context(), func(_ context.Context, _ Session, request WakeRequest) WakeResult {
						if request.ID != id || request.Route != WakePostStop || !request.CanSend() {
							t.Error("retry changed reservation identity or route")
						}
						return WakeRetry
					})
				}
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenService(data, ops)
			if err != nil {
				t.Fatal(err)
			}
			s = reopened
			s.deliverNext(t.Context(), func(context.Context, Session, WakeRequest) WakeResult {
				t.Fatal("restart repeated a native send")
				return WakeFailed
			})
			if interrupted {
				current, err := s.Review(denied.ID)
				if err != nil || current.Status != Denied || current.DeliveryStatus != deliveryUncertain {
					t.Fatalf("interrupted wake: %+v, %v", current.Summary, err)
				}
				if _, err := s.ClaimFeedback(t.Context(), owner, id); !errors.Is(err, ErrConflict) {
					t.Fatalf("uncertain feedback became claimable: %v", err)
				}
				return
			}
			later := time.Now().AddDate(1, 0, 0)
			if count, err := s.PruneHistory(t.Context(), later); err != nil || count != 0 {
				t.Fatalf("pruned open feedback: %d, %v", count, err)
			}
			current, err := s.Review(denied.ID)
			if err != nil || current.Status != Denied || current.DeliveryStatus != deliveryClaimOnly {
				t.Fatalf("safe wake did not become claim-only: %+v, %v", current.Summary, err)
			}
			alias := registerStopFixture(t, s, strings.Repeat("b", 32), "/different-root", time.Now())
			if _, err := s.ClaimFeedback(t.Context(), alias, ""); !errors.Is(err, ErrNotFound) {
				t.Fatalf("next claim exposed feedback in another root: %v", err)
			}
			if _, err := s.ClaimFeedback(t.Context(), alias, id); !errors.Is(err, ErrForbidden) {
				t.Fatalf("targeted claim exposed feedback in another root: %v", err)
			}
			feedback, err := s.ClaimFeedback(t.Context(), owner, "")
			if err != nil || feedback.ID != id || feedback.Text != stopNote {
				t.Fatalf("owner fallback lost its feedback: %+v, %v", feedback, err)
			}
			if err := s.AckFeedback(owner, id, deliveryAcknowledged); err != nil {
				t.Fatal(err)
			}
			if count, err := s.PruneHistory(t.Context(), later); err != nil || count != 1 {
				t.Fatalf("acknowledged fallback pinned its review: %d, %v", count, err)
			}
		})
	}
}

func TestPostStopReservationRechecksFreshActivityAndEnd(t *testing.T) {
	s, err := OpenService(filepath.Join(t.TempDir(), "data"), stopFixtureOps(renderStopFixture))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	at, token := time.Now().Add(-time.Second), strings.Repeat("a", 32)
	owner := registerStopFixture(t, s, token, "/project", at)
	markStopFixture(t, s, "", at, http.StatusForbidden)
	markStopFixture(t, s, token, at, http.StatusOK)
	denied := denyStoppedEdit(t, s, owner)
	s.deliverNext(t.Context(), func(_ context.Context, _ Session, request WakeRequest) WakeResult {
		if request.Route != WakePostStop || !request.CanSend() {
			t.Fatal("initial Stop did not qualify for a native status check")
		}
		registerStopFixture(t, s, strings.Repeat("b", 32), "/new-root", at.Add(time.Millisecond))
		markStopFixture(t, s, token, at, http.StatusOK)
		if request.CanSend() {
			t.Fatal("stale Stop overrode newer activity across trusted roots")
		}
		return WakeDeferred
	})
	postNativeFixture(t, s, "session/end", token, time.Now(), struct{}{}, http.StatusOK)
	s.deliverNext(t.Context(), func(context.Context, Session, WakeRequest) WakeResult {
		t.Fatal("native wake was attempted after SessionEnd")
		return WakeFailed
	})
	current, err := s.Review(denied.ID)
	if err != nil || current.Status != Denied || current.DeliveryStatus != deliveryClaimOnly {
		t.Fatalf("session end should preserve hook pickup: %+v, %v", current.Summary, err)
	}
}

func TestSixthWakeReservationSupersededByFreshStop(t *testing.T) {
	for _, tc := range []struct {
		result WakeResult
		state  string
	}{
		{WakeRetry, deliveryPending},
		{WakeDeferred, deliveryPending},
		{WakeFailed, deliveryPending},
		{WakeUnconfirmed, deliveryUncertain},
		{WakeAccepted, deliveryAcknowledged},
	} {
		t.Run(string(tc.result), func(t *testing.T) {
			s, err := OpenService(filepath.Join(t.TempDir(), "data"), stopFixtureOps(renderStopFixture))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			at, token := time.Now().Add(-time.Second), strings.Repeat("a", 32)
			owner := registerStopFixture(t, s, token, "/project", at)
			markStopFixture(t, s, token, at, http.StatusOK)
			denied := denyStoppedEdit(t, s, owner)
			var id string
			if err := s.db.Update(func(tx *bolt.Tx) error {
				return eachOpenDelivery(tx, func(d Delivery) error {
					id = d.ID
					d.Attempt = 5
					return storeDelivery(tx, d)
				})
			}); err != nil || id == "" {
				t.Fatalf("seed five prior misses: %v", err)
			}
			s.deliverNext(t.Context(), func(_ context.Context, _ Session, request WakeRequest) WakeResult {
				if request.ID != id || request.Route != WakePostStop {
					t.Fatalf("unexpected sixth reservation: %s %s", request.ID, request.Route)
				}
				if tc.state != deliveryPending && !request.CanSend() {
					t.Fatal("reservation was invalid before native acceptance")
				}
				fresh := at.Add(time.Millisecond)
				registerStopFixture(t, s, token, "/project", fresh)
				postNativeFixture(t, s, "feedback/claim", token, time.Time{}, struct{}{}, http.StatusNotFound)
				markStopFixture(t, s, token, fresh, http.StatusOK)
				// Safe connection and status misses can return without calling CanSend.
				return tc.result
			})
			item, err := s.Review(denied.ID)
			if err != nil || item.Status != Denied || item.DeliveryStatus != tc.state {
				t.Fatalf("superseded wake: %+v, %v; want delivery state %s", item.Summary, err, tc.state)
			}
			if tc.state == deliveryPending {
				if err := s.db.View(func(tx *bolt.Tx) error {
					d, err := get[Delivery](tx, deliveries, id)
					if err == nil && d.Attempt != 5 {
						t.Errorf("superseded reservation consumed the final attempt: %d", d.Attempt)
					}
					return err
				}); err != nil {
					t.Fatal(err)
				}
			}
			s.deliverNext(t.Context(), func(_ context.Context, recipient Session, request WakeRequest) WakeResult {
				if tc.state != deliveryPending || recipient.ID != owner.ID || request.ID != id || request.Route != WakePostStop ||
					request.Text != "wake: "+stopNote || !request.CanSend() {
					t.Fatal("unexpected follow-up handoff after the fresh Stop")
				}
				return WakeAccepted
			})
			want := deliveryAcknowledged
			if tc.state == deliveryUncertain {
				want = deliveryUncertain
			}
			if item, err := s.Review(denied.ID); err != nil || item.Status != Denied || item.DeliveryStatus != want {
				t.Fatalf("follow-up: %+v, %v; want delivery state %s", item.Summary, err, want)
			}
		})
	}
}
