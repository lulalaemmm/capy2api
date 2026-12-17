package publicapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"capy2api/internal/config"
	"capy2api/internal/netutil"
)

// Client talks to api.capy.ai/api/v1 with an org API key.
type Client struct {
	base string
	key  string
	http *http.Client
	ua   string
}

// New builds a client for one account's API key.
func New(cfg *config.Config, apiKey string) *Client {
	base := strings.TrimRight(cfg.API.Base, "/") + "/api/v1"
	return &Client{
		base: base,
		key:  apiKey,
		ua:   cfg.API.UserAgent,
		http: &http.Client{
			// No global timeout: the stream lives as long as the turn does and
			// the caller's context governs cancellation.
			Timeout:   0,
			Transport: netutil.NewTransport(0),
		},
	}
}

func (c *Client) do(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rdr = strings.NewReader(string(b))
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rdr)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.ua)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return c.http.Do(req)
}

// StatusError is an HTTP-level rejection from the public API. Its status code
// lets callers distinguish "request definitely not accepted" (safe to fall
// back) from transport errors where the message may already be queued.
type StatusError struct {
	Op     string
	Status int
	Body   string
}

func (e *StatusError) Error() string {
	if strings.TrimSpace(e.Body) == "" {
		return fmt.Sprintf("%s: HTTP %d", e.Op, e.Status)
	}
	return fmt.Sprintf("%s: HTTP %d: %s", e.Op, e.Status, e.Body)
}

// errorText reads a bounded error body so an operator sees Capy's own wording.
func errorText(resp *http.Response) string {
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
	msg := strings.TrimSpace(string(b))
	if msg == "" {
		return fmt.Sprintf("HTTP %d", resp.StatusCode)
	}
	return fmt.Sprintf("HTTP %d: %s", resp.StatusCode, msg)
}

func statusError(op string, resp *http.Response) *StatusError {
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
	return &StatusError{Op: op, Status: resp.StatusCode, Body: strings.TrimSpace(string(b))}
}

// StreamOptions controls GET /threads/{id}/stream.
type StreamOptions struct {
	// After is an exclusive event-ID cursor: events at or before it are not
	// replayed. Reusing a thread without this replays old assistant transcripts
	// as if they were new answers.
	After string
	// UntilRun asks the server to close the stream when the run ends. Leave it
	// off when a just-queued message may not have moved the thread to working
	// yet, because until=run then closes the stream immediately.
	UntilRun bool
}

// StreamThread opens the thread's SSE stream and hands every frame to fn.
func (c *Client) StreamThread(ctx context.Context, threadID string, fn func(Frame) error) error {
	return c.StreamThreadWithOptions(ctx, threadID, StreamOptions{UntilRun: true}, fn)
}

// StreamThreadWithOptions opens the thread's SSE stream with cursor and
// termination controls and hands every frame to fn.
func (c *Client) StreamThreadWithOptions(ctx context.Context, threadID string, opts StreamOptions, fn func(Frame) error) error {
	if threadID == "" {
		return fmt.Errorf("thread id required")
	}
	q := url.Values{}
	if opts.UntilRun {
		q.Set("until", "run")
	}
	if opts.After != "" {
		q.Set("after", opts.After)
	}
	endpoint := c.base + "/threads/" + threadID + "/stream"
	if encoded := q.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("User-Agent", c.ua)
	if opts.After != "" {
		req.Header.Set("Last-Event-ID", opts.After)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("stream thread: %s", errorText(resp))
	}
	defer resp.Body.Close()
	return ReadSSE(resp.Body, fn)
}

// Thread is the subset of GET /threads/{id} the gateway uses.
type Thread struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Title  string `json:"title"`
}

// GetThread fetches thread status; a failed run surfaces here rather than in
// the stream, which only reports stream-level errors.
func (c *Client) GetThread(ctx context.Context, threadID string) (*Thread, error) {
	resp, err := c.do(ctx, http.MethodGet, "/threads/"+threadID, nil)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get thread: %s", errorText(resp))
	}
	defer resp.Body.Close()
	out := &Thread{}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return nil, err
	}
	return out, nil
}

// SendMessageRequest is the body of POST /threads/{id}/message.
type SendMessageRequest struct {
	Text      string          `json:"text"`
	Files     []MessageFile   `json:"files,omitempty"`
	Model     *ModelSelection `json:"model,omitempty"`
	Delivery  string          `json:"delivery,omitempty"`
	ClientKey string          `json:"clientKey,omitempty"`
}

// MessageFile references a file already uploaded through POST /files.
type MessageFile struct {
	FileID string `json:"fileId"`
	Name   string `json:"name"`
}

// ModelSelection matches the documented shape: modelId plus an optional
// reasoning mode.
type ModelSelection struct {
	ModelID       string `json:"modelId"`
	ReasoningMode string `json:"reasoningMode,omitempty"`
}

// SendMessage posts a message into an existing thread.
func (c *Client) SendMessage(ctx context.Context, threadID string, req SendMessageRequest) error {
	if threadID == "" {
		return fmt.Errorf("thread id required")
	}
	if strings.TrimSpace(req.Text) == "" {
		return fmt.Errorf("message text required")
	}
	if req.Delivery == "" {
		req.Delivery = "queue"
	}
	resp, err := c.do(ctx, http.MethodPost, "/threads/"+threadID+"/message", req)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return statusError("send message", resp)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

// Interrupt stops the thread's current run.
func (c *Client) Interrupt(ctx context.Context, threadID string) error {
	resp, err := c.do(ctx, http.MethodPost, "/threads/"+threadID+"/interrupt", nil)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("interrupt: %s", errorText(resp))
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}
