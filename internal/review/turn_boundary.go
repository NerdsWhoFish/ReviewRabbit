package review

import (
	"context"
	"errors"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	NativeActivityHeader = "ReviewRabbit-Activity-At"

	turnActive  = "active"
	turnStopped = "stopped"
	turnEnded   = "ended"
)

type turnBoundary struct {
	SessionID string
	At        time.Time
	State     string
}

func turnObservationTime(header string) (time.Time, error) {
	if header == "" {
		return time.Time{}, nil
	}
	at, err := time.Parse(time.RFC3339Nano, header)
	if err != nil || at.IsZero() || at.After(time.Now().Add(time.Minute)) {
		return time.Time{}, ErrInvalid
	}
	return at, nil
}

func readTurnBoundary(tx *bolt.Tx, thread string) (turnBoundary, error) {
	current, err := get[turnBoundary](tx, turnBoundaries, thread)
	if errors.Is(err, errMissing) {
		err = nil
	}
	return current, err
}

func (s *Service) observeActivity(tx *bolt.Tx, session Session, at time.Time) error {
	if at.IsZero() {
		return nil
	}
	return s.writeTurnBoundary(tx, session, at, turnActive)
}

func (s *Service) writeTurnBoundary(tx *bolt.Tx, session Session, at time.Time, state string) error {
	thread := s.sessionThreadKey(session)
	if thread == session.ID {
		return nil
	}
	current, err := readTurnBoundary(tx, thread)
	if err != nil {
		return err
	}
	if state == turnStopped {
		// A Stop can finish checking lint after another hook has already run.
		if current.State != turnActive || current.SessionID != session.ID || !current.At.Equal(at) {
			return nil
		}
	} else if !at.After(current.At) {
		return nil
	}
	return put(tx, turnBoundaries, thread, turnBoundary{SessionID: session.ID, At: at.UTC(), State: state})
}

func (s *Service) observeStop(ctx context.Context, session Session, at time.Time) error {
	if !nativeSession(session) || at.IsZero() || at.After(time.Now().Add(time.Minute)) {
		return ErrInvalid
	}
	return s.write(ctx, func(tx *bolt.Tx) error {
		return s.writeTurnBoundary(tx, session, at, turnStopped)
	})
}
