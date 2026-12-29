package review

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	inboxOpenCooldown = 15 * time.Second
	maxBrowserStreams = 32
)

// connectBrowser returns nil when the stream cap is reached, so a LAN peer
// cannot hold an unbounded number of event streams open.
func (s *Service) connectBrowser() func() {
	s.mu.Lock()
	if s.browserStreams >= maxBrowserStreams {
		s.mu.Unlock()
		return nil
	}
	s.browserStreams++
	s.lastBrowserOpen = time.Time{}
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		s.browserStreams--
		s.mu.Unlock()
	}
}

func (s *Service) notifyInbox(ctx context.Context, sessionID string) {
	if s.ops.OpenInbox == nil {
		return
	}
	// An import or question can outlive a mode change. Full-change reviews
	// also require approval even when their session is non-blocking.
	owner, err := s.reviewOwner(sessionID)
	if err != nil || owner.Mode != Blocking {
		return
	}
	s.mu.Lock()
	if s.browserStreams != 0 || time.Since(s.lastBrowserOpen) < inboxOpenCooldown {
		s.mu.Unlock()
		return
	}
	s.lastBrowserOpen = time.Now()
	s.mu.Unlock()

	go func() {
		_ = LaunchInbox(context.WithoutCancel(ctx), s.ops.Logger, s.ops.Tracer, s.ops.OpenInbox)
	}()
}

func LaunchInbox(ctx context.Context, logger *slog.Logger, tracer trace.Tracer, open func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ctx, span := tracer.Start(ctx, "review.inbox.open")
	defer span.End()
	err := open(ctx)
	level, outcome := slog.LevelInfo, "opened"
	if err != nil {
		span.SetStatus(codes.Error, "")
		level, outcome = slog.LevelWarn, "failed"
	}
	span.SetAttributes(attribute.String("reviewhatch.outcome", outcome))
	logger.Log(ctx, level, "Inbox browser launch", "reviewhatch.outcome", outcome,
		"trace_id", span.SpanContext().TraceID().String(), "span_id", span.SpanContext().SpanID().String())
	return err
}
