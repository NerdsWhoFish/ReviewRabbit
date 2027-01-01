package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/NerdsWhoFish/ReviewRabbit/internal/review"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

type codexRPC struct {
	ctx     context.Context
	conn    *websocket.Conn
	next    int
	observe func(questionRPCMessage)
}

type codexRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (*codexRPCError) Error() string {
	return "codex app server rejected the request"
}

func (c *codexRPC) notify(method string) error {
	return wsjson.Write(c.ctx, c.conn, map[string]string{"method": method})
}

func (c *codexRPC) call(method string, params any, result any) error {
	c.next++
	if err := wsjson.Write(c.ctx, c.conn, struct {
		ID     int    `json:"id"`
		Method string `json:"method"`
		Params any    `json:"params"`
	}{c.next, method, params}); err != nil {
		return err
	}
	for {
		var response struct {
			questionRPCMessage
			Result json.RawMessage `json:"result"`
			Error  *codexRPCError  `json:"error"`
		}
		if err := wsjson.Read(c.ctx, c.conn, &response); err != nil {
			return err
		}
		if response.Method != "" && c.observe != nil {
			c.observe(response.questionRPCMessage)
		}
		var id int
		if response.Method != "" || json.Unmarshal(response.ID, &id) != nil || id != c.next {
			continue
		}
		if response.Error != nil {
			if len(response.Result) != 0 || response.Error.Message == "" {
				return errors.New("codex app server returned a malformed error")
			}
			return response.Error
		}
		if len(response.Result) == 0 {
			return errors.New("codex app server response has no result")
		}
		if result != nil {
			return json.Unmarshal(response.Result, result)
		}
		return nil
	}
}

func wakeAgent(ctx context.Context, socket string, session review.Session, request review.WakeRequest) review.WakeResult {
	if session.Agent != "codex" {
		return review.WakeFailed
	}
	deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	client, err := connectCodex(deadline, socket)
	if err != nil {
		return review.WakeRetry
	}
	defer func() { _ = client.conn.CloseNow() }()
	thread, err := client.readThread(session)
	if errors.Is(err, errCodexThreadMismatch) {
		return review.WakeFailed
	}
	if err != nil {
		return review.WakeRetry
	}
	if request.Route == review.WakeHeld {
		if thread.Status.Type != "active" || request.HeldTurnID == "" {
			return review.WakeDeferred
		}
		allowed := request.CanSend()
		if deadline.Err() != nil {
			return review.WakeRetry
		}
		if !allowed {
			return review.WakeDeferred
		}
		return steerCodexFeedback(client, thread.ID, request.HeldTurnID, request.Feedback)
	}
	switch thread.Status.Type {
	case "idle":
	case "notLoaded":
		// A different runtime can hold the active thread while the daemon
		// sees only its saved state. Do not cold-resume over newer activity.
		if !request.AllowResume {
			return review.WakeDeferred
		}
	case "active":
		if request.Route == review.WakePostStop {
			return review.WakeDeferred
		}
	default:
		return review.WakeDeferred
	}
	if !request.CanSend() {
		return review.WakeDeferred
	}
	if deadline.Err() != nil {
		return review.WakeRetry
	}
	if result := enqueueCodexFeedback(client, thread.ID, request.Feedback); result != review.WakeAccepted {
		return result
	}
	if thread.Status.Type == "notLoaded" {
		var resumed struct{ Thread codexThread }
		if !request.CanSend() || client.resumeInto(thread.ID, nil, &resumed) != nil || !resumed.Thread.matches(session) {
			return review.WakeUnconfirmed
		}
	}
	return review.WakeAccepted
}

func connectCodex(ctx context.Context, socket string) (*codexRPC, error) {
	if socket == "" {
		base := os.Getenv("CODEX_HOME")
		if base == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil, err
			}
			base = filepath.Join(home, ".codex")
		}
		socket = filepath.Join(base, "app-server-control", "app-server-control.sock")
	}
	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return new(net.Dialer).DialContext(ctx, "unix", socket)
			},
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	conn, _, err := websocket.Dial(ctx, "ws://localhost/", &websocket.DialOptions{HTTPClient: client})
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(2 << 20)
	rpc := &codexRPC{ctx: ctx, conn: conn}
	hello := map[string]any{
		"clientInfo":   map[string]string{"name": "reviewhatch", "version": appVersion()},
		"capabilities": map[string]bool{"experimentalApi": true},
	}
	if err := rpc.call("initialize", hello, nil); err != nil {
		_ = conn.CloseNow()
		return nil, err
	}
	if err := rpc.notify("initialized"); err != nil {
		_ = conn.CloseNow()
		return nil, err
	}
	return rpc, nil
}

var errCodexThreadMismatch = errors.New("codex app server returned a different thread or workspace")

type codexThread struct {
	ID            string          `json:"id"`
	CWD           string          `json:"cwd"`
	Name          json.RawMessage `json:"name"`
	SessionID     string          `json:"sessionId"`
	AgentNickname string          `json:"agentNickname"`
	Source        json.RawMessage `json:"source"`
	Status        struct {
		Type string `json:"type"`
	} `json:"status"`
}

func (c *codexRPC) readThread(session review.Session) (codexThread, error) {
	var lookup struct {
		Thread codexThread `json:"thread"`
	}
	err := c.call("thread/read", map[string]any{"threadId": session.NativeID, "includeTurns": false}, &lookup)
	if err != nil {
		return codexThread{}, err
	}
	if lookup.Thread.ID == "" || lookup.Thread.CWD == "" {
		return codexThread{}, errors.New("codex app server did not return a thread identity")
	}
	if !lookup.Thread.matches(session) {
		return codexThread{}, errCodexThreadMismatch
	}
	return lookup.Thread, nil
}

func (t codexThread) matches(session review.Session) bool {
	if t.ID != session.NativeID || !filepath.IsAbs(t.CWD) {
		return false
	}
	root, err := filepath.EvalSymlinks(t.CWD)
	relative, relErr := filepath.Rel(session.Root, root)
	return err == nil && relErr == nil && filepath.IsLocal(relative)
}

func codexTitle(ctx context.Context, socket string, session review.Session) (string, error) {
	client, err := connectCodex(ctx, socket)
	if err != nil {
		return "", err
	}
	defer func() { _ = client.conn.CloseNow() }()
	thread, err := client.readThread(session)
	if err != nil {
		return "", err
	}
	// An absent field can come from an older app server. A null title is unnamed.
	if len(thread.Name) == 0 {
		return "", errors.New("codex app server did not report a thread name")
	}
	var name string
	if err := json.Unmarshal(thread.Name, &name); err != nil {
		return "", err
	}
	return name, nil
}

// resume subscribes to a thread. Codex replays the thread's pending server
// requests before it answers, so observe is the only place to catch them.
func (c *codexRPC) resume(threadID string, observe func(questionRPCMessage)) error {
	return c.resumeInto(threadID, observe, nil)
}

func (c *codexRPC) resumeInto(threadID string, observe func(questionRPCMessage), result any) error {
	c.observe = observe
	defer func() { c.observe = nil }()
	return c.call("thread/resume", map[string]any{"threadId": threadID, "excludeTurns": true}, result)
}

func queueCodexFeedback(client *codexRPC, session review.Session, feedback review.Feedback) bool {
	thread, err := client.readThread(session)
	if err != nil || enqueueCodexFeedback(client, thread.ID, feedback) != review.WakeAccepted {
		return false
	}
	return thread.Status.Type != "notLoaded" || client.resume(thread.ID, nil) == nil
}

func enqueueCodexFeedback(client *codexRPC, threadID string, feedback review.Feedback) review.WakeResult {
	request := map[string]any{
		"threadId": threadID, "clientUserMessageId": feedback.ID,
		"input": []map[string]any{{"type": "text", "text": feedback.Text, "text_elements": []any{}}},
	}
	var queued struct {
		Submission struct {
			ID              string `json:"id"`
			ClientMessageID string `json:"clientUserMessageId"`
		} `json:"queuedSubmission"`
	}
	if err := client.call("thread/queue/add", request, &queued); err != nil {
		return codexSendFailure(err)
	}
	if queued.Submission.ID == "" || queued.Submission.ClientMessageID != feedback.ID {
		return review.WakeUnconfirmed
	}
	return review.WakeAccepted
}

func steerCodexFeedback(client *codexRPC, threadID, turnID string, feedback review.Feedback) review.WakeResult {
	var response struct {
		TurnID string `json:"turnId"`
	}
	if err := client.call("turn/steer", codexSteerInput(threadID, turnID, feedback), &response); err != nil {
		return codexSendFailure(err)
	}
	if response.TurnID != turnID {
		return review.WakeUnconfirmed
	}
	return review.WakeAccepted
}

func codexSteerInput(threadID, turnID string, feedback review.Feedback) map[string]any {
	return map[string]any{
		"threadId": threadID, "expectedTurnId": turnID, "clientUserMessageId": feedback.ID,
		"input": []map[string]any{{"type": "text", "text": feedback.Text, "text_elements": []any{}}},
	}
}

func codexSendFailure(err error) review.WakeResult {
	var rejected *codexRPCError
	if errors.As(err, &rejected) {
		switch rejected.Code {
		case -32600, -32601, -32602, -32001: // Codex rejects a full inbound queue before dispatch.
			return review.WakeRetry
		}
	}
	// An internal error can occur after dispatch. Only explicit request rejects are safe to retry.
	return review.WakeUnconfirmed
}
