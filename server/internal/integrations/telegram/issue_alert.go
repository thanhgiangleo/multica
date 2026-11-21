package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"
)

// IssueAlertSender sends fixed, server-generated notifications using an existing
// installation. It does not connect a second agent to the bot or expose its token.
type IssueAlertSender struct {
	decrypt Decrypter
	apiBase string
	client  *http.Client
}

func NewIssueAlertSender(decrypt Decrypter) *IssueAlertSender {
	return &IssueAlertSender{decrypt: decrypt, client: &http.Client{Timeout: 15 * time.Second}}
}

// IssueAlertError never contains provider text, URLs, or credentials. Unknown
// outcomes must not be retried automatically: Telegram has no idempotency key.
type IssueAlertError struct {
	Kind       string
	RetryAfter time.Duration
	Unknown    bool
}

func (e *IssueAlertError) Error() string { return "telegram issue alert: " + e.Kind }

func (s *IssueAlertSender) Send(ctx context.Context, config json.RawMessage, chatID int64, text string) (int64, error) {
	if s == nil || s.decrypt == nil || chatID <= 0 || text == "" {
		return 0, &IssueAlertError{Kind: "invalid-target"}
	}
	creds, err := decodeCredentials(config, s.decrypt)
	if err != nil {
		return 0, &IssueAlertError{Kind: "installation-unavailable"}
	}
	botID, err := parseBotID(creds.BotToken)
	if err != nil || botID != creds.BotID {
		return 0, &IssueAlertError{Kind: "installation-unavailable"}
	}
	api := newBotAPI(s.apiBase, creds.BotToken, s.client)
	message, err := api.SendMessage(ctx, sendMessageParams{ChatID: chatID, Text: text})
	if err != nil {
		if wait, ok := retryAfter(err); ok {
			return 0, &IssueAlertError{Kind: "rate-limited", RetryAfter: wait}
		}
		var response *apiError
		if errors.As(err, &response) && response.Code >= 400 && response.Code < 500 {
			return 0, &IssueAlertError{Kind: "telegram-rejected"}
		}
		return 0, &IssueAlertError{Kind: "delivery-unconfirmed", Unknown: true}
	}
	if message.MessageID <= 0 || message.Chat.ID != chatID {
		return 0, &IssueAlertError{Kind: "delivery-unconfirmed", Unknown: true}
	}
	return message.MessageID, nil
}

// ParseIssueAlertChatID accepts only private Telegram user chat IDs.
func ParseIssueAlertChatID(value string) (int64, bool) {
	chatID, err := strconv.ParseInt(value, 10, 64)
	return chatID, err == nil && chatID > 0 && strconv.FormatInt(chatID, 10) == value
}
