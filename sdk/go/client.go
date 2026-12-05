// Package bamboo provides an HTTP and SSE client for Bamboo Agent.
package bamboo

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
)

// Object carries Bamboo JSON fields that may expand with new server versions.
type Object map[string]any

// ChatQueued means an admitted input is waiting on a background activation.
const ChatQueued = "queued"

type ChatResult struct {
	SessionID   string          `json:"session_id"`
	Status      string          `json:"status"`
	StreamURL   string          `json:"stream_url"`
	MessageID   string          `json:"message_id,omitempty"`
	IngressSeq  *uint64         `json:"ingress_seq,omitempty"`
	GoalCommand json.RawMessage `json:"goal_command,omitempty"`
	RunID       string          `json:"run_id,omitempty"`
	Sync        json.RawMessage `json:"sync,omitempty"`
	StartError  json.RawMessage `json:"start_error,omitempty"`
}

type Execution struct {
	SessionID string          `json:"session_id"`
	Status    string          `json:"status"`
	EventsURL string          `json:"events_url"`
	RunID     string          `json:"run_id,omitempty"`
	Sync      json.RawMessage `json:"sync,omitempty"`
}

type StopResult struct {
	Success   bool   `json:"success"`
	SessionID string `json:"session_id"`
	RunID     string `json:"run_id"`
}

type ActiveRuns struct {
	Sessions []struct {
		SessionID string `json:"session_id"`
		RunID     string `json:"run_id"`
		StartedAt string `json:"started_at"`
	} `json:"sessions"`
}

type AgentEvent struct {
	Type    string          `json:"type"`
	Content string          `json:"content"`
	Data    json.RawMessage `json:"-"`
}

type APIError struct {
	Status int
	Body   string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("Bamboo API returned HTTP %d", e.Status)
}

type Options struct {
	Token    string
	DeviceID string
	// HTTPClient can supply a custom transport. Its redirect policy is replaced.
	HTTPClient *http.Client
}

type Client struct {
	baseURL  string
	token    string
	deviceID string
	http     http.Client
}

func NewClient(baseURL string, options Options) (*Client, error) {
	base, err := url.Parse(baseURL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") ||
		base.Hostname() == "" || base.User != nil || strings.ContainsAny(baseURL, "?#") {
		return nil, errors.New("Bamboo base URL must be HTTP(S) without credentials, query, or fragment")
	}
	if (options.Token == "") != (options.DeviceID == "") {
		return nil, errors.New("Bamboo device authentication requires both Token and DeviceID")
	}
	endpoint := strings.TrimRight(base.String(), "/")
	if !strings.HasSuffix(strings.TrimRight(base.EscapedPath(), "/"), "/api/v1") {
		endpoint += "/api/v1"
	}
	httpClient := options.HTTPClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	client := *httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{baseURL: endpoint, token: options.Token, deviceID: options.DeviceID, http: client}, nil
}

func (c *Client) Bootstrap(ctx context.Context) (Object, error) {
	return requestJSON[Object](ctx, c, http.MethodGet, "/bootstrap", nil, nil)
}

// Chat submits a message and starts or queues its turn. Supply session_id in the request to continue an existing session.
func (c *Client) Chat(ctx context.Context, request Object, idempotencyKey string) (ChatResult, error) {
	return requestJSON[ChatResult](ctx, c, http.MethodPost, "/chat", request, mutationHeaders(idempotencyKey))
}

// Resume continues the saved session without appending a user message.
func (c *Client) Resume(ctx context.Context, id string, execution Object, idempotencyKey string) (Execution, error) {
	if err := validateSessionID(id); err != nil {
		return Execution{}, err
	}
	if execution == nil {
		execution = Object{}
	}
	return requestJSON[Execution](ctx, c, http.MethodPost, "/chat", Object{
		"action": "resume", "session_id": id, "execution": execution,
	}, mutationHeaders(idempotencyKey))
}

func (c *Client) GetSession(ctx context.Context, id string) (Object, error) {
	path, err := sessionPath(id)
	if err != nil {
		return nil, err
	}
	return requestJSON[Object](ctx, c, http.MethodGet, path, nil, nil)
}

func (c *Client) ActiveRuns(ctx context.Context) (ActiveRuns, error) {
	return requestJSON[ActiveRuns](ctx, c, http.MethodGet, "/runs/active", nil, nil)
}

func (c *Client) History(ctx context.Context, id string) (Object, error) {
	path, err := sessionPath(id)
	if err != nil {
		return nil, err
	}
	return requestJSON[Object](ctx, c, http.MethodGet, path+"/history", nil, nil)
}

// ReplyTo returns the visible reply to this input, or an empty string while it is pending.
func (c *Client) ReplyTo(ctx context.Context, sessionID, inputID string) (string, error) {
	path, err := sessionPath(sessionID)
	if err != nil {
		return "", err
	}
	if inputID == "" {
		return "", errors.New("a Bamboo input ID is required")
	}
	type message struct {
		Phase     string            `json:"phase"`
		Role      string            `json:"role"`
		Content   string            `json:"content"`
		ToolCalls []json.RawMessage `json:"tool_calls"`
	}
	type history struct {
		SessionID string    `json:"session_id"`
		IsDelta   bool      `json:"is_delta"`
		Truncated bool      `json:"truncated"`
		Messages  []message `json:"messages"`
	}
	query := url.Values{"since_message_id": {inputID}, "require_cursor": {"true"}}
	result, err := requestJSON[history](ctx, c, http.MethodGet, path+"/history?"+query.Encode(), nil, nil)
	if err != nil || result.SessionID != sessionID || !result.IsDelta || result.Truncated {
		return "", err
	}
	for _, m := range result.Messages {
		if m.Role == "user" {
			break
		}
		if m.Role == "assistant" && m.Phase != "commentary" && strings.TrimSpace(m.Content) != "" && len(m.ToolCalls) == 0 {
			return m.Content, nil
		}
	}
	return "", nil
}

// Events opens a session subscription. The caller must close it.
func (c *Client) Events(ctx context.Context, id string) (*EventStream, error) {
	path, err := sessionPath(id)
	if err != nil {
		return nil, err
	}
	response, err := c.request(ctx, http.MethodGet, path+"/events", "text/event-stream", nil, nil)
	if err != nil {
		return nil, err
	}
	return &EventStream{response.Body, bufio.NewReader(response.Body), false}, nil
}

// Stop cancels the selected run. Older servers may ignore the run ID header,
// so verify the server's capability before issuing the mutation.
func (c *Client) Stop(ctx context.Context, id, runID string) (StopResult, error) {
	path, err := sessionPath(id)
	if err != nil {
		return StopResult{}, err
	}
	if len(runID) == 0 || len(runID) > 128 || strings.IndexFunc(runID, func(r rune) bool {
		return r < '!' || r > '~'
	}) >= 0 {
		return StopResult{}, errors.New("invalid Bamboo run ID")
	}
	bootstrap, err := c.Bootstrap(ctx)
	if err != nil {
		return StopResult{}, err
	}
	server, _ := bootstrap["server"].(map[string]any)
	capabilities, _ := bootstrap["capabilities"].([]any)
	if server["product"] == "bamboo" {
		for _, capability := range capabilities {
			if capability == "http.single_chat_turn.v1" {
				headers := make(http.Header)
				headers.Set("Bamboo-Run-Id", runID)
				stopped, err := requestJSON[StopResult](ctx, c, http.MethodPost, path+"/stop", nil, headers)
				if err == nil && (!stopped.Success || stopped.SessionID != id || stopped.RunID != runID) {
					return StopResult{}, errors.New("Bamboo did not confirm cancellation of the selected run")
				}
				return stopped, err
			}
		}
	}
	return StopResult{}, errors.New("Bamboo server does not advertise exact run cancellation")
}

func validateSessionID(id string) error {
	if id == "" || id == "." || id == ".." {
		return errors.New("invalid Bamboo session ID")
	}
	return nil
}

func sessionPath(id string) (string, error) {
	if err := validateSessionID(id); err != nil {
		return "", err
	}
	return "/sessions/" + url.PathEscape(id), nil
}

func mutationHeaders(key string) http.Header {
	headers := make(http.Header)
	if key != "" {
		headers.Set("Idempotency-Key", key)
	}
	return headers
}

func requestJSON[T any](ctx context.Context, c *Client, method, path string, body Object, headers http.Header) (T, error) {
	var result T
	response, err := c.request(ctx, method, path, "application/json", body, headers)
	if err != nil {
		return result, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return result, err
	}
	if err := decodeObject(data, &result); err != nil {
		var zero T
		return zero, err
	}
	return result, nil
}

func decodeObject(data []byte, target any) error {
	if !bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) {
		return errors.New("expected a Bamboo JSON object")
	}
	return json.Unmarshal(data, target)
}

func (c *Client) request(ctx context.Context, method, path, accept string, body Object, headers http.Header) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return nil, err
	}
	for key, values := range headers {
		request.Header[key] = values
	}
	request.Header.Set("Accept", accept)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
		// Keep any retry of a mutation under the caller's control.
		request.GetBody = nil
	}
	if c.token != "" {
		request.Header.Set("Authorization", "Bearer "+c.token)
		request.Header.Set("X-Device-Id", c.deviceID)
	}
	response, err := c.http.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		defer response.Body.Close()
		data, err := io.ReadAll(response.Body)
		if err != nil {
			return nil, err
		}
		return nil, &APIError{response.StatusCode, string(data)}
	}
	mediaType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if mediaType != accept {
		response.Body.Close()
		return nil, fmt.Errorf("expected Bamboo content type %s", accept)
	}
	return response, nil
}

// EventStream reads one Bamboo session SSE subscription, in order.
type EventStream struct {
	body   io.ReadCloser
	reader *bufio.Reader
	done   bool
}

func (s *EventStream) Close() error {
	return s.body.Close()
}

// Next returns io.EOF after [DONE] and io.ErrUnexpectedEOF after an incomplete stream.
func (s *EventStream) Next() (AgentEvent, error) {
	if s.done {
		return AgentEvent{}, io.EOF
	}
	var data []string
	for {
		line, err := s.reader.ReadString('\n')
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return AgentEvent{}, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line != "" {
			if line == "data" || strings.HasPrefix(line, "data:") {
				value := strings.TrimPrefix(line, "data")
				data = append(data, strings.TrimPrefix(strings.TrimPrefix(value, ":"), " "))
			}
			continue
		}
		if len(data) == 0 {
			continue
		}
		payload := strings.Join(data, "\n")
		data = nil
		switch payload {
		case "[KEEPALIVE]":
			continue
		case "[DONE]":
			s.done = true
			return AgentEvent{}, io.EOF
		}
		event := AgentEvent{Data: json.RawMessage(payload)}
		if err := decodeObject(event.Data, &event); err != nil {
			return AgentEvent{}, err
		}
		if event.Type == "" {
			return AgentEvent{}, errors.New("Bamboo event is missing its type")
		}
		return event, nil
	}
}
