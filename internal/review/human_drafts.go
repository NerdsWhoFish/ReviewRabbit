package review

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"

	bolt "go.etcd.io/bbolt"
)

var errDraftChanged = errors.New("this draft changed or was already sent; refresh the review and check the note")

type HumanDraftNote struct {
	ID      string `json:"id"`
	Version string `json:"version,omitempty"`
	Comment
}

type humanDraftChange struct {
	Note     *HumanDraftNote `json:"note,omitempty"`
	Sequence uint64          `json:"draftSequence"`
}

func sentDraftIndex(item Review, id string) int {
	return slices.IndexFunc(item.Annotations, func(note Annotation) bool { return note.SentDraftID == id })
}

func (s *Service) humanDraftNoteRequest(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Revision string          `json:"revision"`
		ID       string          `json:"id"`
		Comment  json.RawMessage `json:"comment"`
	}
	if !decode(w, r, &input) {
		return
	}
	var comment *Comment
	if err := json.Unmarshal(input.Comment, &comment); err != nil {
		reply(w, nil, ErrInvalid)
		return
	}
	change, err := s.saveHumanDraft(r.Context(), r.PathValue("id"), input.Revision, input.ID, comment)
	reply(w, change, err)
}

func (s *Service) saveHumanDraft(ctx context.Context, reviewID, revision, noteID string, comment *Comment) (humanDraftChange, error) {
	if !validLabel(noteID, 80) {
		return humanDraftChange{}, ErrInvalid
	}
	ctx, span := s.ops.Tracer.Start(ctx, "review.human_draft.save")
	defer span.End()
	changed := false
	var saved humanDraftChange
	err := s.write(ctx, func(tx *bolt.Tx) error {
		item, err := s.visibleReview(tx, reviewID)
		if err != nil {
			return err
		}
		if item.Kind != "edit" || item.Revision != revision {
			return ErrConflict
		}
		if sentDraftIndex(item.Review, noteID) >= 0 {
			return errDraftChanged
		}
		switch item.Status {
		case Pending, Released, Applied, ApplyFailed, Approved, Denied:
		default:
			return ErrConflict
		}
		saved.Sequence = item.DraftSequence
		index := slices.IndexFunc(item.HumanDrafts, func(note HumanDraftNote) bool { return note.ID == noteID })
		if comment == nil {
			if index < 0 {
				return nil
			}
			item.HumanDrafts = slices.Delete(item.HumanDrafts, index, index+1)
		} else {
			trimmed := *comment
			trimmed.Body = strings.TrimSpace(trimmed.Body)
			if !ValidComment(item.Review, trimmed) {
				return ErrInvalid
			}
			note := HumanDraftNote{ID: noteID, Version: rand.Text(), Comment: trimmed}
			if index < 0 {
				if len(item.HumanDrafts) >= 200 || len(item.HumanDrafts)+len(item.Annotations) >= maxReviewAnnotations {
					return ErrInvalid
				}
				item.HumanDrafts = append(item.HumanDrafts, note)
			} else if item.HumanDrafts[index].Comment != trimmed {
				item.HumanDrafts[index] = note
			} else {
				saved.Note = &item.HumanDrafts[index]
				return nil
			}
			saved.Note = &note
		}
		item.DraftSequence++
		saved.Sequence = item.DraftSequence
		changed = true
		// A draft changes the review detail without moving the Inbox entry.
		return storeReview(tx, item)
	})
	recordChangeOutcome(span, changed, err)
	if err == nil && changed {
		s.changed()
	}
	return saved, err
}

type draftNoteSend struct {
	Revision string   `json:"revision"`
	ID       string   `json:"id"`
	Version  string   `json:"version,omitempty"`
	Comment  *Comment `json:"comment,omitempty"`
}

func (s *Service) sendDraftNoteRequest(w http.ResponseWriter, r *http.Request) {
	var input draftNoteSend
	if decode(w, r, &input) {
		note, err := s.sendDraftNote(r.Context(), r.PathValue("id"), input)
		reply(w, note, err)
	}
}

func (s *Service) sendDraftNote(ctx context.Context, id string, input draftNoteSend) (Annotation, error) {
	if !validLabel(input.ID, 80) {
		return Annotation{}, ErrInvalid
	}
	ctx, span := s.ops.Tracer.Start(ctx, "review.human_draft.send")
	defer span.End()
	data, _ := json.Marshal(input)
	identity := tokenDigest(string(data))
	var sent Annotation
	changed := false
	err := s.write(ctx, func(tx *bolt.Tx) error {
		item, err := s.visibleReview(tx, id)
		if err != nil {
			return err
		}
		if item.Revision != input.Revision {
			return ErrConflict
		}
		owner, err := get[Session](tx, sessions, item.SessionID)
		if err != nil {
			return err
		}
		if !s.sessionAuthorized(owner) {
			return ErrForbidden
		}
		if item.PullRequest != nil {
			if err := s.checkPRQuestion(tx, item.Review, owner); err != nil {
				return err
			}
		}
		// A lost response can be retried after a decision or delivery has settled.
		if previous, ok := item.DraftSends[input.ID]; ok {
			if previous != identity {
				return errDraftChanged
			}
			index := sentDraftIndex(item.Review, input.ID)
			if index < 0 {
				return errMissing
			}
			sent = item.Annotations[index]
			return nil
		}
		if sentDraftIndex(item.Review, input.ID) >= 0 {
			return errDraftChanged
		}
		if item.Status != Pending {
			return ErrConflict
		}
		if item.AgentReviewPending {
			return errAgentReviewPending
		}
		var event string
		var comment Comment
		switch item.Kind {
		case "edit":
			if item.Mode != Blocking || input.Comment != nil || !validLabel(input.Version, 80) {
				return ErrInvalid
			}
			index := slices.IndexFunc(item.HumanDrafts, func(note HumanDraftNote) bool { return note.ID == input.ID })
			if index < 0 || item.HumanDrafts[index].Version != input.Version {
				return errDraftChanged
			}
			comment, event = item.HumanDrafts[index].Comment, EditQuestionEvent
			item.HumanDrafts = slices.Delete(item.HumanDrafts, index, index+1)
			item.DraftSequence++
		case LocalChangeKind, GitHubPR:
			if input.Version != "" || input.Comment == nil {
				return ErrInvalid
			}
			comment, event = *input.Comment, LocalChangeQuestionEvent
			if item.Kind == GitHubPR {
				event = PRQuestionEvent
			}
		default:
			return ErrInvalid
		}
		if err := addAnnotations(&item.Review, "human", []Comment{comment}); err != nil {
			return err
		}
		note := &item.Annotations[len(item.Annotations)-1]
		note.SentDraftID = input.ID
		delivery := newFeedback(item.Review, event, []Comment{note.Comment})
		delivery.AnnotationID = note.ID
		if !slices.Contains(owner.Capabilities, "wake") {
			delivery.State = deliveryClaimOnly
		}
		note.DeliveryStatus = delivery.State
		if err := storeDelivery(tx, delivery); err != nil {
			return err
		}
		if item.DraftSends == nil {
			item.DraftSends = make(map[string]string)
		}
		item.DraftSends[input.ID] = identity
		sent, changed = *note, true
		return storeReview(tx, item)
	})
	recordChangeOutcome(span, changed, err)
	if err == nil && changed {
		s.changed()
	}
	return sent, err
}

func humanDraftComments(item Review) []Comment {
	comments := make([]Comment, 0, len(item.HumanDrafts))
	for _, note := range item.HumanDrafts {
		comments = append(comments, note.Comment)
	}
	return comments
}

func consumeHumanDrafts(item *Review, comments []Comment) {
	if len(item.HumanDrafts) == 0 || len(comments) == 0 {
		return
	}
	// The operator might have saved notes in another tab after opening the
	// decision form. Consume only notes actually included in the submission.
	consumed := make(map[Comment]int, len(comments))
	for _, comment := range comments {
		comment.Body = strings.TrimSpace(comment.Body)
		consumed[comment]++
	}
	removeHumanDrafts(item, func(note HumanDraftNote) bool {
		if consumed[note.Comment] == 0 {
			return false
		}
		consumed[note.Comment]--
		return true
	})
}

func removeHumanDrafts(item *Review, remove func(HumanDraftNote) bool) {
	before := len(item.HumanDrafts)
	item.HumanDrafts = slices.DeleteFunc(item.HumanDrafts, remove)
	if len(item.HumanDrafts) != before {
		item.DraftSequence++
	}
}

func recordDecisionDrafts(item *Review, decision *Decision) error {
	if decision.Drafts == nil {
		if err := addAnnotations(item, "human", decision.Comments); err != nil {
			return err
		}
		consumeHumanDrafts(item, decision.Comments)
		return nil
	}
	if len(decision.Comments) != 0 || len(decision.Drafts) > maxReviewComments {
		return ErrInvalid
	}
	used := make(map[string]bool, len(decision.Drafts))
	stored := make(map[string]HumanDraftNote, len(item.HumanDrafts))
	for _, note := range item.HumanDrafts {
		stored[note.ID] = note
	}
	for _, draft := range decision.Drafts {
		if !validLabel(draft.ID, 80) || used[draft.ID] {
			return ErrInvalid
		}
		if sentDraftIndex(*item, draft.ID) >= 0 {
			return errDraftChanged
		}
		draft.Body = strings.TrimSpace(draft.Body)
		if note, present := stored[draft.ID]; present {
			if note != draft {
				return errDraftChanged
			}
		} else if draft.Version != "" {
			return errDraftChanged
		}
		used[draft.ID] = true
		decision.Comments = append(decision.Comments, draft.Comment)
	}
	start := len(item.Annotations)
	if err := addAnnotations(item, "human", decision.Comments); err != nil {
		return err
	}
	for i, draft := range decision.Drafts {
		item.Annotations[start+i].SentDraftID = draft.ID
	}
	removeHumanDrafts(item, func(note HumanDraftNote) bool { return used[note.ID] })
	return nil
}
