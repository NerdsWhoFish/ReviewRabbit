package review

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	bolt "go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	deliveryPending      = "pending"
	deliveryWaking       = "waking"
	deliveryNotified     = "notified"
	deliveryClaimOnly    = "claim_only"
	deliveryClaimed      = "claimed"
	deliveryAcknowledged = "delivered"
	deliveryUncertain    = "uncertain"
	deliveryFailed       = "failed"
	deliveryExpired      = "expired"
	approvalNoticeTTL    = 5 * time.Minute
	claimRetries         = 3
	wakeAttempts         = 6
)

var (
	errRender        = errors.New("render review feedback")
	errDeliveryMoved = errors.New("delivery changed while rendering")
)

func queueFeedback(tx *bolt.Tx, item *Review, event string, comments []Comment) error {
	delivery := Delivery{ID: rand.Text(), SessionID: item.SessionID, ReviewID: item.ID,
		Event: event, State: deliveryPending, Comments: comments, CreatedAt: time.Now().UTC()}
	item.DeliveryStatus = deliveryPending
	return storeDelivery(tx, delivery)
}

// storeDelivery is the only way to write a delivery record; it keeps the
// open-delivery index in step with the record's state.
func storeDelivery(tx *bolt.Tx, delivery Delivery) error {
	if err := put(tx, deliveries, delivery.ID, delivery); err != nil {
		return err
	}
	return indexDelivery(tx, delivery)
}

// Claim-only feedback stays indexed for unaddressed claims and retention,
// but only pending feedback is eligible for automatic wake.
func openDelivery(d Delivery) bool {
	switch d.State {
	case deliveryPending, deliveryNotified, deliveryClaimOnly, deliveryWaking, deliveryClaimed:
		return true
	}
	return false
}

// eachOpenDelivery visits indexed open deliveries. It rechecks each record's
// state so a stale index entry can only cost a lookup, never a wrong result.
func eachOpenDelivery(tx *bolt.Tx, visit func(Delivery) error) error {
	var ids []string
	if err := tx.Bucket(openDeliveries).ForEach(func(key, _ []byte) error {
		ids = append(ids, string(key))
		return nil
	}); err != nil {
		return err
	}
	for _, id := range ids {
		item, err := get[Delivery](tx, deliveries, id)
		if errors.Is(err, errMissing) {
			continue
		}
		if err != nil {
			return err
		}
		if openDelivery(item) {
			if err := visit(item); err != nil {
				return err
			}
		}
	}
	return nil
}

// hasWaiter is safe to call inside a storage transaction: s.mu is only ever
// held briefly and never while waiting on storage.
func (s *Service) hasWaiter(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.waiters[id]
	return ok
}

func (s *Service) ClaimFeedback(ctx context.Context, session Session, id string) (Feedback, error) {
	if s.ops.Render == nil {
		return Feedback{}, ErrNotFound
	}
	ctx, span := s.ops.Tracer.Start(ctx, "review.feedback.claim")
	defer span.End()
	for range claimRetries {
		feedback, err := s.claimOnce(ctx, session, id)
		if errors.Is(err, errDeliveryMoved) && id == "" {
			continue
		}
		if errors.Is(err, errDeliveryMoved) {
			err = ErrConflict
		}
		if err != nil {
			span.SetStatus(codes.Error, "")
			return Feedback{}, err
		}
		s.changed()
		return feedback, nil
	}
	return Feedback{}, ErrNotFound
}

// claimOnce renders outside any transaction so a slow renderer cannot hold
// the bbolt writer lock. The claim commits only if the delivery is unchanged.
func (s *Service) claimOnce(ctx context.Context, session Session, id string) (Feedback, error) {
	var selected Delivery
	var item storedReview
	now := time.Now()
	err := s.db.View(func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if id != "" {
			var err error
			selected, err = get[Delivery](tx, deliveries, id)
			if err != nil {
				return err
			}
			if selected.SessionID != session.ID {
				return ErrForbidden
			}
			if !claimable(selected) || selected.expiredApprovalNotice(now) {
				return ErrConflict
			}
		} else {
			if err := eachOpenDelivery(tx, func(candidate Delivery) error {
				if candidate.SessionID != session.ID || !claimable(candidate) || candidate.expiredApprovalNotice(now) ||
					candidate.ReservedUntil.After(now) || s.hasWaiter(candidate.ReviewID) ||
					(selected.ID != "" && !candidate.CreatedAt.Before(selected.CreatedAt)) {
					return nil
				}
				review, err := get[storedReview](tx, reviews, candidate.ReviewID)
				if err != nil {
					return err
				}
				if s.prReviewAllowed(review.Review) {
					selected = candidate
				}
				return nil
			}); err != nil {
				return err
			}
			if selected.ID == "" {
				return ErrNotFound
			}
		}
		var err error
		item, err = get[storedReview](tx, reviews, selected.ReviewID)
		if err != nil {
			return err
		}
		if !s.prReviewAllowed(item.Review) {
			return ErrForbidden
		}
		return nil
	})
	if err != nil {
		return Feedback{}, err
	}
	rendered, err := s.ops.Render(session, item.Review, selected)
	if err != nil {
		return Feedback{}, fmt.Errorf("%w: %w", errRender, err)
	}
	err = s.write(ctx, func(tx *bolt.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		current, err := get[Delivery](tx, deliveries, selected.ID)
		if err != nil {
			return err
		}
		if !sameDeliveryState(current, selected) {
			return errDeliveryMoved
		}
		now := time.Now()
		if current.expiredApprovalNotice(now) || (id == "" && (current.ReservedUntil.After(now) || s.hasWaiter(current.ReviewID))) {
			return errDeliveryMoved
		}
		latest, err := get[storedReview](tx, reviews, current.ReviewID)
		if err != nil {
			return err
		}
		if !s.prReviewAllowed(latest.Review) {
			return ErrForbidden
		}
		current.State, current.ClaimedAt = deliveryClaimed, time.Now().UTC()
		current.ReservedUntil = time.Time{}
		return saveDelivery(tx, current)
	})
	if err != nil {
		return Feedback{}, err
	}
	return Feedback{ID: selected.ID, Text: rendered}, nil
}

func sameDeliveryState(current, observed Delivery) bool {
	return current.State == observed.State && current.Attempt == observed.Attempt &&
		current.ClaimedAt.Equal(observed.ClaimedAt) && current.ReservedUntil.Equal(observed.ReservedUntil)
}

func (s *Service) WaitFeedback(ctx context.Context, session Session, wait time.Duration) (Feedback, error) {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	for {
		changed := s.Changed()
		item, err := s.ClaimFeedback(ctx, session, "")
		if !errors.Is(err, ErrNotFound) {
			return item, err
		}
		select {
		case <-ctx.Done():
			return Feedback{}, ErrNotFound
		case <-changed:
		}
	}
}

func claimable(d Delivery) bool {
	return d.State == deliveryPending || d.State == deliveryNotified || d.State == deliveryClaimOnly
}

func (d Delivery) approvalNotice() bool {
	return d.Event == "approve_with_notes" && len(d.Comments) == 0
}

func (d Delivery) expiredApprovalNotice(now time.Time) bool {
	return d.approvalNotice() && !now.Before(d.CreatedAt.Add(approvalNoticeTTL))
}

func (s *Service) AckFeedback(session Session, id, state string) error {
	if state != deliveryAcknowledged && state != deliveryUncertain && state != deliveryFailed {
		return ErrInvalid
	}
	err := s.db.Update(func(tx *bolt.Tx) error {
		item, err := get[Delivery](tx, deliveries, id)
		if err != nil {
			return err
		}
		if item.SessionID != session.ID {
			return ErrForbidden
		}
		if item.State == state {
			return nil
		}
		if item.State != deliveryClaimed && item.State != deliveryUncertain {
			return ErrConflict
		}
		item.State = state
		return saveDelivery(tx, item)
	})
	if err == nil {
		s.changed()
	}
	return err
}

func saveDelivery(tx *bolt.Tx, delivery Delivery) error {
	if err := storeDelivery(tx, delivery); err != nil {
		return err
	}
	review, err := get[storedReview](tx, reviews, delivery.ReviewID)
	if err != nil {
		return err
	}
	review.DeliveryStatus = delivery.State
	if delivery.State == deliveryExpired {
		return storeReview(tx, review)
	}
	return saveReview(tx, review)
}

type WakeRoute string

const (
	WakeReview   WakeRoute = "review"
	WakePostStop WakeRoute = "post_stop"
	WakeDetached WakeRoute = "detached"
	wakeNoHost   WakeRoute = "claim_only"
)

type WakeResult string

const (
	WakeAccepted    WakeResult = "accepted"
	WakeRetry       WakeResult = "safe_miss"
	WakeDeferred    WakeResult = "deferred"
	WakeFailed      WakeResult = "rejected"
	WakeUnconfirmed WakeResult = "unconfirmed"
	WakeNotified    WakeResult = "notified"
	wakeClaimOnly   WakeResult = "claim_only"
	wakeSuperseded  WakeResult = "superseded"
)

type WakeRequest struct {
	Feedback
	Route       WakeRoute
	AllowResume bool
	// CanSend revalidates the reservation before a native side effect. A
	// failure after queue acceptance must not put the feedback back in flight.
	CanSend func() bool
}

type WakeFunc func(context.Context, Session, WakeRequest) WakeResult

func (s *Service) Deliver(ctx context.Context, wake WakeFunc) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	pruned, swept := time.Now(), time.Time{}
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.deliverNext(ctx, wake)
			if now.Sub(swept) >= handoffSweepInterval {
				swept = now
				s.flagUnconfirmedHandoffs(ctx, now)
				s.sweepEditQueues(ctx, now)
			}
			if now.Sub(pruned) >= pruneInterval {
				pruned = now
				_, _ = s.PruneHistory(ctx, now)
			}
		}
	}
}

const (
	HandoffUnconfirmed    = "unconfirmed"
	handoffConfirmTimeout = 2 * time.Minute
	handoffSweepInterval  = 15 * time.Second
)

func handoffOverdue(item storedReview, now time.Time) bool {
	return item.Status == Released && item.HandedOff && item.Handoff == "" &&
		!now.Before(item.HandedOffAt.Add(handoffConfirmTimeout))
}

// flagUnconfirmedHandoffs marks released edits whose hook never reported
// applying them, because a lost response otherwise reads as Released forever.
func (s *Service) flagUnconfirmedHandoffs(ctx context.Context, now time.Time) {
	var overdue []string
	if err := s.db.View(func(tx *bolt.Tx) error {
		return eachActiveReview(tx, func(item storedReview) error {
			if handoffOverdue(item, now) {
				overdue = append(overdue, item.ID)
			}
			return nil
		})
	}); err != nil || len(overdue) == 0 {
		if err != nil {
			s.warnFailure(ctx, "Could not check unconfirmed handoffs", err)
		}
		return
	}
	ctx, span := s.ops.Tracer.Start(ctx, "review.handoff.unconfirmed")
	defer span.End()
	flagged := 0
	err := s.write(ctx, func(tx *bolt.Tx) error {
		for _, id := range overdue {
			item, err := get[storedReview](tx, reviews, id)
			if err != nil {
				return err
			}
			if !handoffOverdue(item, now) {
				continue
			}
			item.Handoff = HandoffUnconfirmed
			if err := storeReview(tx, item); err != nil {
				return err
			}
			flagged++
		}
		return nil
	})
	span.SetAttributes(attribute.Int("reviewhatch.handoff.unconfirmed", flagged))
	if err != nil {
		span.SetStatus(codes.Error, "")
		s.warnFailure(ctx, "Could not flag unconfirmed handoffs", err)
		return
	}
	if flagged > 0 {
		s.changed()
	}
}

func (s *Service) warnFailure(ctx context.Context, message string, err error) {
	kind := failureKind(err)
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("reviewhatch.failure_kind", kind))
	s.ops.Logger.WarnContext(ctx, message, "reviewhatch.failure_kind", kind)
}

func (s *Service) deliverNext(ctx context.Context, wake WakeFunc) {
	ctx, span := s.ops.Tracer.Start(ctx, "review.feedback.wake")
	defer span.End()
	found, body, err := s.reserveWake(ctx)
	if err != nil {
		span.SetAttributes(attribute.String("reviewhatch.wake.outcome", "reserve_error"))
		span.SetStatus(codes.Error, "")
		s.warnFailure(ctx, "Could not reserve review feedback", err)
		return
	}
	if found.chosen.ID == "" {
		span.SetAttributes(attribute.String("reviewhatch.wake.outcome", "no_reservation"))
		return
	}
	delivery := found.chosen
	host := "other"
	if nativeSession(found.session) {
		host = found.session.Agent
	}
	span.SetAttributes(attribute.String("reviewhatch.wake.host", host), attribute.String("reviewhatch.wake.route", string(found.route)))
	outcome := wakeClaimOnly
	if found.route != wakeNoHost {
		// A detached edit's last activity can be the hook that timed out.
		outcome = wake(ctx, found.session, WakeRequest{
			Feedback: Feedback{ID: delivery.ID, Text: body}, Route: found.route,
			AllowResume: found.route == WakeDetached || found.boundary.State != turnActive,
			CanSend:     func() bool { return ctx.Err() == nil && s.wakeStillEligible(ctx, found) },
		})
	}
	outcome, state, err := s.recordWakeResult(ctx, found, outcome)
	span.SetAttributes(attribute.String("reviewhatch.wake.outcome", string(outcome)), attribute.String("reviewhatch.wake.state", state))
	if state == deliveryFailed || state == deliveryUncertain || err != nil {
		span.SetStatus(codes.Error, "")
	}
	if err != nil {
		s.warnFailure(ctx, "Could not record feedback wake result", err)
	} else {
		traceContext := span.SpanContext()
		s.ops.Logger.InfoContext(ctx, "Resolved feedback wake reservation", "reviewhatch.wake.host", host,
			"reviewhatch.wake.route", string(found.route), "reviewhatch.wake.outcome", string(outcome), "reviewhatch.wake.state", state,
			"trace_id", traceContext.TraceID().String(), "span_id", traceContext.SpanID().String())
	}
	s.changed()
}

func (s *Service) recordWakeResult(ctx context.Context, found wakeCandidate, outcome WakeResult) (WakeResult, string, error) {
	if found.route == wakeNoHost {
		return wakeClaimOnly, deliveryClaimOnly, nil // Saved without an in-flight handoff.
	}
	delivery := found.chosen
	unsent := false
	var state string
	switch outcome {
	case WakeAccepted:
		state = deliveryAcknowledged
	case WakeNotified:
		state = deliveryNotified
	case WakeFailed:
		unsent = true
		state = deliveryFailed
	case WakeRetry, WakeDeferred:
		unsent = true
		state = deliveryPending
		if delivery.Attempt >= wakeAttempts {
			state = deliveryClaimOnly
		}
	default:
		outcome = WakeUnconfirmed
		state = deliveryUncertain
	}
	err := s.write(ctx, func(tx *bolt.Tx) error {
		current, err := get[Delivery](tx, deliveries, delivery.ID)
		if err != nil {
			return err
		}
		if !sameDeliveryState(current, delivery) {
			return nil
		}
		if unsent {
			boundary, _, err := s.wakeRoute(tx, found.session, found.review)
			if err != nil {
				return err
			}
			// A new Stop can miss its claim while this wake is in flight.
			// Refund a confirmed non-handoff so the new boundary can wake now.
			if boundary != found.boundary {
				outcome, state = wakeSuperseded, deliveryPending
				current.Attempt--
				current.ClaimedAt = time.Time{}
			}
		}
		current.State = state
		return saveDelivery(tx, current)
	})
	return outcome, state, err
}

type wakeCandidate struct {
	session  Session
	review   storedReview
	chosen   Delivery
	expired  []Delivery
	boundary turnBoundary
	route    WakeRoute
}

// selectWake reads without a write transaction so an idle Inbox does not
// commit (and fsync) once per tick.
func (s *Service) selectWake(now time.Time) (wakeCandidate, error) {
	var found wakeCandidate
	err := s.db.View(func(tx *bolt.Tx) error {
		return eachOpenDelivery(tx, func(item Delivery) error {
			if claimable(item) && item.expiredApprovalNotice(now) {
				found.expired = append(found.expired, item)
				return nil
			}
			// Codex can hold queued input behind a long-running turn.
			if item.approvalNotice() {
				return nil
			}
			if item.State != deliveryPending || item.ReservedUntil.After(now) || s.hasWaiter(item.ReviewID) ||
				(found.chosen.ID != "" && !item.CreatedAt.Before(found.chosen.CreatedAt)) {
				return nil
			}
			if now.Before(item.ClaimedAt.Add(time.Duration(item.Attempt*item.Attempt) * time.Second)) {
				return nil
			}
			agent, err := get[Session](tx, sessions, item.SessionID)
			if err != nil {
				return err
			}
			if !s.sessionAuthorized(agent) || !slices.Contains(agent.Capabilities, "wake") {
				return nil
			}
			review, err := get[storedReview](tx, reviews, item.ReviewID)
			if err != nil {
				return err
			}
			if s.prReviewAllowed(review.Review) {
				boundary, route, err := s.wakeRoute(tx, agent, review)
				if err != nil {
					return err
				}
				found.session, found.chosen, found.review, found.boundary, found.route = agent, item, review, boundary, route
			}
			return nil
		})
	})
	return found, err
}

func (s *Service) wakeRoute(tx *bolt.Tx, session Session, item storedReview) (turnBoundary, WakeRoute, error) {
	if session.Agent != "codex" {
		return turnBoundary{}, WakeReview, nil
	}
	boundary, err := readTurnBoundary(tx, s.sessionThreadKey(session))
	switch {
	case boundary.State == turnEnded || (boundary.SessionID != "" && boundary.SessionID != session.ID):
		return boundary, wakeNoHost, err
	case boundary.State == turnStopped:
		return boundary, WakePostStop, err
	case item.Kind == "edit" && item.Detached:
		return boundary, WakeDetached, err
	default:
		return boundary, WakeReview, err
	}
}

func (s *Service) wakeEligible(tx *bolt.Tx, found wakeCandidate) (bool, error) {
	if s.hasWaiter(found.chosen.ReviewID) || !s.sessionAuthorized(found.session) {
		return false, nil
	}
	item, err := get[storedReview](tx, reviews, found.chosen.ReviewID)
	if err != nil || !s.prReviewAllowed(item.Review) {
		return false, err
	}
	boundary, route, err := s.wakeRoute(tx, found.session, item)
	return boundary == found.boundary && route == found.route, err
}

func (s *Service) wakeStillEligible(ctx context.Context, found wakeCandidate) bool {
	eligible := false
	err := s.db.View(func(tx *bolt.Tx) error {
		current, err := get[Delivery](tx, deliveries, found.chosen.ID)
		if err != nil || !sameDeliveryState(current, found.chosen) {
			return err
		}
		eligible, err = s.wakeEligible(tx, found)
		return err
	})
	if err != nil {
		s.warnFailure(ctx, "Could not recheck feedback wake reservation", err)
	}
	return eligible
}

func (s *Service) expireApprovalNotices(ctx context.Context, observed []Delivery, now time.Time) error {
	expired := 0
	err := s.write(ctx, func(tx *bolt.Tx) error {
		for _, notice := range observed {
			item, err := get[Delivery](tx, deliveries, notice.ID)
			if err != nil {
				return err
			}
			if !claimable(item) || !item.expiredApprovalNotice(now) {
				continue
			}
			item.State = deliveryExpired
			if err := saveDelivery(tx, item); err != nil {
				return err
			}
			expired++
		}
		return nil
	})
	if err == nil && expired > 0 {
		s.ops.Logger.InfoContext(ctx, "Expired detached approval notices", "count", expired)
		s.changed()
	}
	return err
}

func (s *Service) reserveWake(ctx context.Context) (wakeCandidate, string, error) {
	if s.ops.Render == nil {
		return wakeCandidate{}, "", nil
	}
	now := time.Now()
	found, err := s.selectWake(now)
	if err != nil {
		return wakeCandidate{}, "", err
	}
	if len(found.expired) > 0 {
		if err := s.expireApprovalNotices(ctx, found.expired, now); err != nil {
			return wakeCandidate{}, "", err
		}
	}
	if found.chosen.ID == "" {
		return wakeCandidate{}, "", nil
	}
	chosen := found.chosen
	event := chosen
	event.Event = "wake"
	var body string
	if found.route != wakeNoHost {
		event.Rendered, err = s.ops.Render(found.session, found.review.Review, chosen)
		if err == nil {
			body, err = s.ops.Render(found.session, found.review.Review, event)
		}
	}
	rendered := err == nil
	reserved := false
	err = s.write(ctx, func(tx *bolt.Tx) error {
		current, err := get[Delivery](tx, deliveries, chosen.ID)
		if err != nil {
			return err
		}
		if !sameDeliveryState(current, chosen) {
			return nil
		}
		eligible, err := s.wakeEligible(tx, found)
		if err != nil || !eligible {
			return err
		}
		if !rendered {
			current.ClaimedAt = now.UTC().Add(5 * time.Second)
			current.Attempt = max(current.Attempt, 1)
			return storeDelivery(tx, current)
		}
		if found.route == wakeNoHost {
			current.State = deliveryClaimOnly
		} else {
			current.State, current.ClaimedAt = deliveryWaking, now.UTC()
			current.Attempt++
		}
		chosen = current
		reserved = true
		return saveDelivery(tx, current)
	})
	if err != nil || !reserved {
		return wakeCandidate{}, "", err
	}
	found.chosen = chosen
	return found, body, nil
}

// failureKind maps an internal error to a bounded label that is safe to log
// and attach to spans without exposing paths, identifiers, or content.
func failureKind(err error) string {
	var syntax *json.SyntaxError
	var typed *json.UnmarshalTypeError
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, errMissing):
		return "missing"
	case errors.Is(err, errRender):
		return "render"
	case errors.As(err, &syntax), errors.As(err, &typed):
		return "decode"
	case errors.Is(err, bolterrors.ErrDatabaseNotOpen), errors.Is(err, bolterrors.ErrTimeout):
		return "unavailable"
	case errors.Is(err, bolterrors.ErrTxClosed), errors.Is(err, bolterrors.ErrDatabaseReadOnly),
		errors.Is(err, bolterrors.ErrMaxSizeReached), errors.Is(err, bolterrors.ErrBucketNotFound):
		return "storage"
	default:
		return "unknown"
	}
}
