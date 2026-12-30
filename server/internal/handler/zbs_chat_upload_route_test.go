package handler

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/redis/go-redis/v9"
)

// An upload opened on one instance is continued and completed through another.
func TestChunkedChatUploadAcrossInstances(t *testing.T) {
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" || testHandler == nil {
		t.Skip("needs REDIS_TEST_URL and the test database")
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { rdb.Close() })
	storage := testHandler.Storage
	testHandler.Storage = &mockStorage{}
	t.Cleanup(func() { testHandler.Storage = storage })

	instance := func() (*Handler, *httptest.Server) {
		h := *testHandler
		h.chatUploads = &chatUploadStore{uploads: map[string]*chatUpload{}}
		router := chi.NewRouter()
		router.Post("/api/chat-uploads", h.InitChunkedUpload)
		router.Put("/api/chat-uploads/{id}/chunk", h.PutChunk)
		router.Post("/api/chat-uploads/{id}/complete", h.CompleteChunkedUpload)
		server := httptest.NewServer(router)
		t.Cleanup(server.Close)
		h.chatUploadRoute = &chatUploadRoute{rdb: rdb, self: server.URL}
		return &h, server
	}
	owner, ownerServer := instance()
	_, other := instance()

	call := func(method, url, body string, want int) string {
		t.Helper()
		req, err := http.NewRequest(method, url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-User-ID", testUserID)
		req.Header.Set("X-Workspace-ID", testWorkspaceID)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		buf := new(strings.Builder)
		if _, err := io.Copy(buf, res.Body); err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != want {
			t.Fatalf("%s %s: status %d, want %d: %s", method, url, res.StatusCode, want, buf)
		}
		return buf.String()
	}
	created := call("POST", ownerServer.URL+"/api/chat-uploads", `{"filename":"a.txt","size":10}`, http.StatusCreated)
	var res struct {
		ID string `json:"upload_id"`
	}
	if err := json.Unmarshal([]byte(created), &res); err != nil || !owner.chatUploads.has(res.ID) {
		t.Fatalf("init: %s", created)
	}
	path := "/api/chat-uploads/" + res.ID
	call("PUT", other.URL+path+"/chunk?offset=0", "hello", http.StatusNoContent)
	call("PUT", ownerServer.URL+path+"/chunk?offset=5", "world", http.StatusNoContent)
	call("POST", other.URL+path+"/complete", "{}", http.StatusOK)
}
