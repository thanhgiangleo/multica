package telegram

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRelayRoutesJSONDownloadAndMultipart(t *testing.T) {
	const token = "test-only-bot-token"
	var seen []string
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.String(), token) {
			t.Errorf("token leaked in URL: %s", r.URL.Path)
		}
		if r.Header.Get(relayTokenHeader) != token || r.Header.Get("Authorization") != "Bearer test-only-relay-key" {
			t.Errorf("missing relay headers on %s", r.URL.Path)
		}
		seen = append(seen, r.URL.Path)
		switch r.URL.Path {
		case "/dynamic/getMe":
			fmt.Fprint(w, `{"ok":true,"result":{"id":1}}`)
		case "/dynamic/downloadFile":
			if r.Method != http.MethodPost {
				t.Errorf("download method: %s", r.Method)
			}
			body, _ := io.ReadAll(r.Body)
			if string(body) != `{"file_path":"photos/a.jpg"}` {
				t.Errorf("download body: %s", body)
			}
			w.Header().Set("Content-Type", "image/jpeg")
			fmt.Fprint(w, "jpeg")
		case "/dynamic/sendPhoto":
			if !strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data;") {
				t.Errorf("not multipart")
			}
			if err := r.ParseMultipartForm(1024); err != nil {
				t.Error(err)
			}
			if r.FormValue("chat_id") != "42" {
				t.Errorf("chat_id: %s", r.FormValue("chat_id"))
			}
			fmt.Fprint(w, `{"ok":true,"result":{"message_id":7}}`)
		default:
			t.Errorf("unexpected route: %s", r.URL.Path)
		}
	}))
	defer relay.Close()
	api := &botAPI{base: relay.URL + "/dynamic", token: token, relayAPIKey: "test-only-relay-key", client: relay.Client()}
	if _, err := api.GetMe(context.Background()); err != nil {
		t.Fatal(err)
	}
	data, contentType, err := api.DownloadFile(context.Background(), "photos/a.jpg", 10)
	if err != nil || string(data) != "jpeg" || contentType != "image/jpeg" {
		t.Fatalf("download: %q %q %v", data, contentType, err)
	}
	if _, err := api.SendMedia(context.Background(), sendMediaParams{ChatID: 42, Field: "photo", Filename: "a.jpg", Data: []byte("jpeg")}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 3 {
		t.Fatalf("seen %v", seen)
	}
}

func TestRelayRejectsRedirectWithoutForwardingCredentials(t *testing.T) {
	const token = "test-only-bot-token"
	redirected := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected = true
	}))
	defer target.Close()
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer relay.Close()
	api := &botAPI{base: relay.URL, token: token, relayAPIKey: "test-only-relay-key", client: relay.Client()}
	if _, err := api.GetMe(context.Background()); err == nil {
		t.Fatal("redirect should fail")
	}
	if redirected {
		t.Fatal("credentials forwarded to redirect target")
	}
}
