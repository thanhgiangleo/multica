package telegram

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
	"path"
	"strings"
)

const (
	relayURLEnv      = "MULTICA_TELEGRAM_RELAY_URL"
	relayAPIKeyEnv   = "MULTICA_TELEGRAM_RELAY_API_KEY"
	relayTokenHeader = "X-Telegram-Bot-Token"
)

// telegramAPIEndpointFromEnv keeps direct Telegram access as the default for
// local development while allowing production deployments to route every Bot
// API call through the dynamic HTTPS relay. Both relay variables are required:
// silently falling back to api.telegram.org on a partially configured server
// would recreate the network failure the relay is meant to avoid.
func telegramAPIEndpointFromEnv() (base, relayAPIKey string, err error) {
	base = strings.TrimSpace(os.Getenv(relayURLEnv))
	relayAPIKey = strings.TrimSpace(os.Getenv(relayAPIKeyEnv))
	if base == "" && relayAPIKey == "" {
		return defaultAPIBase, "", nil
	}
	if base == "" || relayAPIKey == "" {
		return "", "", fmt.Errorf("telegram: %s and %s must be set together", relayURLEnv, relayAPIKeyEnv)
	}
	parsed, parseErr := url.Parse(base)
	if parseErr != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", "", fmt.Errorf("telegram: %s must be an HTTPS URL without credentials, query, or fragment", relayURLEnv)
	}
	return strings.TrimRight(base, "/"), relayAPIKey, nil
}

// methodURL is the Bot API method endpoint: the bot-token path on Telegram, or
// the token-free method path on the relay, which takes the token as a header.
func (a *botAPI) methodURL(method string) string {
	if a.relayAPIKey != "" {
		return a.base + "/" + method
	}
	return a.base + "/bot" + a.token + "/" + method
}

// newFileDownloadRequest builds the file download for a path getFile
// returned. Telegram serves it by GET under the bot-token path; the relay
// takes a downloadFile POST. The path is validated and escaped either way.
func (a *botAPI) newFileDownloadRequest(ctx context.Context, filePath string, maxBytes int64) (*http.Request, error) {
	if a.configErr != nil {
		return nil, a.configErr
	}
	if !validTelegramFilePath(filePath) || maxBytes <= 0 {
		return nil, errors.New("telegram: invalid file path or size limit")
	}
	method := http.MethodGet
	requestURL := a.base + "/file/bot" + a.token + "/" + escapeTelegramFilePath(filePath)
	var body io.Reader
	if a.relayAPIKey != "" {
		method = http.MethodPost
		requestURL = a.base + "/downloadFile"
		encoded, err := json.Marshal(struct {
			FilePath string `json:"file_path"`
		}{FilePath: filePath})
		if err != nil {
			return nil, fmt.Errorf("telegram: encode downloadFile params: %w", err)
		}
		body = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, requestURL, body)
	if err != nil {
		return nil, errors.New("telegram: build file download request failed")
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	a.applyRelayHeaders(req)
	return req, nil
}

// perform refuses relay redirects so credentials cannot be forwarded to a new host.
func (a *botAPI) perform(req *http.Request) (*http.Response, error) {
	if a.relayAPIKey == "" {
		return a.client.Do(req)
	}
	client := *a.client
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return client.Do(req)
}

func (a *botAPI) applyRelayHeaders(req *http.Request) {
	if a.relayAPIKey == "" {
		return
	}
	req.Header.Set("Authorization", "Bearer "+a.relayAPIKey)
	req.Header.Set(relayTokenHeader, a.token)
}

func validTelegramFilePath(filePath string) bool {
	if filePath == "" || len(filePath) > 1024 || strings.HasPrefix(filePath, "/") ||
		strings.Contains(filePath, "\\") || strings.ContainsAny(filePath, "\r\n?#") {
		return false
	}
	cleaned := path.Clean(filePath)
	return cleaned == filePath && cleaned != "." && !strings.HasPrefix(cleaned, "../")
}

func escapeTelegramFilePath(filePath string) string {
	parts := strings.Split(filePath, "/")
	for i := range parts {
		parts[i] = url.PathEscape(parts[i])
	}
	return strings.Join(parts, "/")
}
