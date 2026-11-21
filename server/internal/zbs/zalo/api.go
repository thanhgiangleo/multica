package zalo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode"
)

const defaultAPIBase = "https://bot-api.zaloplatforms.com"
const maxResponseBytes int64 = 1 << 20
const maxMessageRunes = 1900

// requestError deliberately excludes the URL: Zalo embeds the bot token in its path.
type requestError struct {
	method string
	cause  error
}

func (e *requestError) Error() string { return fmt.Sprintf("zalo: %s request failed", e.method) }
func (e *requestError) Unwrap() error { return e.cause }

type apiError struct {
	Code        int
	Description string
}

// Description is untrusted upstream text and may echo the credential; never print it.
func (e *apiError) Error() string { return fmt.Sprintf("zalo API error %d", e.Code) }

var ErrConflict = errors.New("zalo: another consumer is polling this bot")

type botAPI struct {
	base, token string
	client      *http.Client
}

func newBotAPI(base, token string, client *http.Client) *botAPI {
	if base == "" {
		base = os.Getenv("MULTICA_ZALO_API_BASE_URL")
	}
	if base == "" {
		base = defaultAPIBase
	}
	if client == nil {
		client = &http.Client{Timeout: 40 * time.Second}
	}
	// Copy supplied clients so redirect policy cannot mutate another integration's client.
	copyClient := *client
	copyClient.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	return &botAPI{base: strings.TrimRight(base, "/"), token: token, client: &copyClient}
}
func (a *botAPI) call(ctx context.Context, method string, params any, out any) error {
	endpoint, err := url.Parse(a.base)
	if err != nil || endpoint.Scheme != "https" || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return &requestError{method, errors.New("invalid HTTPS API base")}
	}
	if err := validateBotToken(a.token); err != nil {
		return &requestError{method, err}
	}
	body, err := json.Marshal(params)
	if err != nil {
		return &requestError{method, err}
	}
	endpoint.Path = strings.TrimRight(endpoint.Path, "/") + "/bot" + a.token + "/" + method
	// Keep the token out of escaped errors, log fields, and URL query strings.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return &requestError{method, errors.New("cannot construct request")}
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return &requestError{method, errors.New("network request failed")}
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return &requestError{method, errors.New("API redirect refused")}
	}
	var env struct {
		OK          bool            `json:"ok"`
		Result      json.RawMessage `json:"result"`
		ErrorCode   int             `json:"error_code"`
		Description string          `json:"description"`
	}
	bounded := io.LimitReader(resp.Body, maxResponseBytes+1)
	data, err := io.ReadAll(bounded)
	if err != nil {
		return &requestError{method, errors.New("read response failed")}
	}
	if len(data) > int(maxResponseBytes) {
		return &requestError{method, errors.New("response too large")}
	}
	if err := json.Unmarshal(data, &env); err != nil {
		return &requestError{method, errors.New("invalid response JSON")}
	}
	if !env.OK || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		code := env.ErrorCode
		if code == 0 {
			code = resp.StatusCode
		}
		if code == http.StatusConflict {
			return ErrConflict
		}
		return &apiError{Code: code}
	}
	if out != nil && len(env.Result) > 0 && string(env.Result) != "null" {
		if err := json.Unmarshal(env.Result, out); err != nil {
			return &requestError{method, errors.New("invalid result JSON")}
		}
	}
	return nil
}

type Bot struct {
	ID          ZaloID `json:"id"`
	DisplayName string `json:"display_name"`
	AccountName string `json:"account_name"`
}

func (a *botAPI) GetMe(ctx context.Context) (Bot, error) {
	var b Bot
	err := a.call(ctx, "getMe", map[string]any{}, &b)
	return b, err
}

type WebhookInfo struct {
	URL string `json:"url"`
}

func (a *botAPI) GetWebhookInfo(ctx context.Context) (WebhookInfo, error) {
	var w WebhookInfo
	err := a.call(ctx, "getWebhookInfo", map[string]any{}, &w)
	return w, err
}

type ZaloID string

// UnmarshalJSON handles Zalo numeric or string identifiers without floating-point loss.
func (id *ZaloID) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		*id = ZaloID(s)
		return nil
	}
	if len(data) == 0 || data[0] < '0' || data[0] > '9' {
		return errors.New("invalid Zalo id")
	}
	for _, c := range data {
		if c < '0' || c > '9' {
			return errors.New("invalid Zalo id")
		}
	}
	*id = ZaloID(data)
	return nil
}

type Sender struct {
	ID          ZaloID `json:"id"`
	DisplayName string `json:"display_name"`
	IsBot       bool   `json:"is_bot"`
}
type Chat struct {
	ID       ZaloID `json:"id"`
	ChatType string `json:"chat_type"`
}
type Message struct {
	MessageID ZaloID          `json:"message_id"`
	From      Sender          `json:"from"`
	Chat      Chat            `json:"chat"`
	Text      string          `json:"text"`
	Photo     json.RawMessage `json:"photo"`
	PhotoURL  string          `json:"photo_url"`
	Caption   string          `json:"caption"`
}
type Update struct {
	EventName string  `json:"event_name"`
	Message   Message `json:"message"`
}

func (a *botAPI) GetUpdates(ctx context.Context) ([]Update, error) {
	var raw json.RawMessage
	err := a.call(ctx, "getUpdates", map[string]any{"timeout": 30}, &raw)
	var apiErr *apiError
	if errors.As(err, &apiErr) && apiErr.Code == http.StatusRequestTimeout {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var updates []Update
	if raw[0] == '[' {
		err = json.Unmarshal(raw, &updates)
	} else {
		var u Update
		err = json.Unmarshal(raw, &u)
		updates = []Update{u}
	}
	if err != nil {
		return nil, &requestError{"getUpdates", errors.New("invalid update JSON")}
	}
	return updates, nil
}

// SendChatAction shows the documented, self-expiring "typing" state.
func (a *botAPI) SendChatAction(ctx context.Context, chatID string) error {
	return a.call(ctx, "sendChatAction", map[string]any{"chat_id": chatID, "action": "typing"}, nil)
}

type sentMessage struct {
	MessageID ZaloID `json:"message_id"`
}

func (a *botAPI) SendMessage(ctx context.Context, chatID, text string) ([]string, error) {
	chunks := splitMessage(text, maxMessageRunes)
	ids := make([]string, 0, len(chunks))
	for _, chunk := range chunks {
		var sent sentMessage
		if err := a.call(ctx, "sendMessage", map[string]any{"chat_id": chatID, "text": chunk}, &sent); err != nil {
			return ids, err
		}
		if sent.MessageID == "" {
			return ids, errors.New("zalo: sendMessage returned no message id")
		}
		ids = append(ids, string(sent.MessageID))
	}
	return ids, nil
}
func splitMessage(text string, limit int) []string {
	if limit <= 0 {
		return nil
	}
	rest := []rune(strings.TrimSpace(text))
	var chunks []string
	for len(rest) > 0 {
		n := len(rest)
		if n > limit {
			n = limit
			bound := n
			for bound > limit/2 && !unicode.IsSpace(rest[bound-1]) {
				bound--
			}
			if bound > limit/2 {
				n = bound
			}
		}
		chunk := strings.TrimSpace(string(rest[:n]))
		if chunk != "" {
			chunks = append(chunks, chunk)
		}
		rest = rest[n:]
	}
	return chunks
}
