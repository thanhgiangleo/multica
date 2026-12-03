package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
)

// withChunkID attaches the chi URL param the chunked handlers read.
func withChunkID(req *http.Request, id string) *http.Request {
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("id", id)
	return req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
}

func initChunkedUpload(t *testing.T, size int64) string {
	t.Helper()
	body := fmt.Sprintf(`{"filename":"big.bin","size":%d}`, size)
	req := httptest.NewRequest("POST", "/api/chat-uploads", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-User-ID", testUserID)
	req.Header.Set("X-Workspace-ID", testWorkspaceID)
	w := httptest.NewRecorder()
	testHandler.InitChunkedUpload(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("init chunked upload: expected 201, got %d: %s", w.Code, w.Body.String())
	}
	var resp map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode init response: %v", err)
	}
	if resp["upload_id"] == "" {
		t.Fatalf("init response missing upload id: %s", w.Body.String())
	}
	id := resp["upload_id"]
	// Tests share one process-local store; release the slot so a test that
	// leaves an upload open cannot starve the per-user concurrency limit.
	t.Cleanup(func() {
		req := httptest.NewRequest("DELETE", "/api/chat-uploads/"+id, nil)
		req.Header.Set("X-User-ID", testUserID)
		req.Header.Set("X-Workspace-ID", testWorkspaceID)
		w := httptest.NewRecorder()
		testHandler.AbortChunkedUpload(w, withChunkID(req, id))
	})
	return id
}

func putChunk(t *testing.T, uploadID, userID string, offset int64, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest("PUT", fmt.Sprintf("/api/chat-uploads/%s/chunk?offset=%d", uploadID, offset), strings.NewReader(body))
	req.Header.Set("X-User-ID", userID)
	req.Header.Set("X-Workspace-ID", testWorkspaceID)
	req = withChunkID(req, uploadID)
	w := httptest.NewRecorder()
	testHandler.PutChunk(w, req)
	return w
}

func completeChunkedUpload(t *testing.T, uploadID, userID string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest("POST", "/api/chat-uploads/"+uploadID+"/complete", strings.NewReader("{}"))
	req.Header.Set("X-User-ID", userID)
	req.Header.Set("X-Workspace-ID", testWorkspaceID)
	req = withChunkID(req, uploadID)
	w := httptest.NewRecorder()
	testHandler.CompleteChunkedUpload(w, req)
	return w
}

func TestChunkedChatUploadStoresAttachment(t *testing.T) {
	store := &mockStorage{}
	origStorage := testHandler.Storage
	testHandler.Storage = store
	t.Cleanup(func() { testHandler.Storage = origStorage })

	payload := "hello chunked world"
	uploadID := initChunkedUpload(t, int64(len(payload)))

	if w := putChunk(t, uploadID, testUserID, 0, payload); w.Code != http.StatusNoContent {
		t.Fatalf("put chunk: expected 204, got %d: %s", w.Code, w.Body.String())
	}

	w := completeChunkedUpload(t, uploadID, testUserID)
	if w.Code != http.StatusOK {
		t.Fatalf("complete: expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var resp AttachmentResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode complete response: %v", err)
	}
	t.Cleanup(func() {
		testPool.Exec(context.Background(), `DELETE FROM attachment WHERE id = $1`, resp.ID)
	})
	if resp.ID == "" {
		t.Fatalf("complete response missing attachment id: %s", w.Body.String())
	}
	if resp.SizeBytes != int64(len(payload)) {
		t.Fatalf("expected size %d, got %d", len(payload), resp.SizeBytes)
	}
	// The attachment stays unbound until the message that carries it is sent,
	// like the other composer upload paths.
	if resp.ChatSessionID != nil {
		t.Fatalf("chunked draft upload should not be bound to a session yet: %s", w.Body.String())
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if store.uploadStreamCalls != 1 {
		t.Fatalf("expected one streaming upload, got %d", store.uploadStreamCalls)
	}
	found := false
	for _, data := range store.files {
		if string(data) == payload {
			found = true
		}
	}
	if !found {
		t.Fatalf("stored object does not contain the uploaded bytes: %v", store.files)
	}
}

func TestChunkedChatUploadRejectsOversize(t *testing.T) {
	store := &mockStorage{}
	origStorage := testHandler.Storage
	testHandler.Storage = store
	t.Cleanup(func() { testHandler.Storage = origStorage })

	body := fmt.Sprintf(`{"filename":"huge.bin","size":%d}`, int64(maxChatAttachmentSize)+1)
	req := httptest.NewRequest("POST", "/api/chat-uploads", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-User-ID", testUserID)
	req.Header.Set("X-Workspace-ID", testWorkspaceID)
	w := httptest.NewRecorder()
	testHandler.InitChunkedUpload(w, req)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize init: expected 413, got %d: %s", w.Code, w.Body.String())
	}
}

func TestChunkedChatUploadRequiresWorkspace(t *testing.T) {
	store := &mockStorage{}
	origStorage := testHandler.Storage
	testHandler.Storage = store
	t.Cleanup(func() { testHandler.Storage = origStorage })

	req := httptest.NewRequest("POST", "/api/chat-uploads", strings.NewReader(`{"filename":"a.bin","size":5}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-User-ID", testUserID)
	w := httptest.NewRecorder()
	testHandler.InitChunkedUpload(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("missing workspace: expected 400, got %d: %s", w.Code, w.Body.String())
	}
}

func TestChunkedChatUploadRejectsIncomplete(t *testing.T) {
	store := &mockStorage{}
	origStorage := testHandler.Storage
	testHandler.Storage = store
	t.Cleanup(func() { testHandler.Storage = origStorage })

	uploadID := initChunkedUpload(t, 10)
	if w := putChunk(t, uploadID, testUserID, 0, "short"); w.Code != http.StatusNoContent {
		t.Fatalf("put chunk: expected 204, got %d: %s", w.Code, w.Body.String())
	}
	if w := completeChunkedUpload(t, uploadID, testUserID); w.Code != http.StatusConflict {
		t.Fatalf("incomplete complete: expected 409, got %d: %s", w.Code, w.Body.String())
	}
}

func TestChunkedChatUploadRejectsOffsetMismatch(t *testing.T) {
	store := &mockStorage{}
	origStorage := testHandler.Storage
	testHandler.Storage = store
	t.Cleanup(func() { testHandler.Storage = origStorage })

	uploadID := initChunkedUpload(t, 10)
	if w := putChunk(t, uploadID, testUserID, 0, "12345"); w.Code != http.StatusNoContent {
		t.Fatalf("put first chunk: expected 204, got %d: %s", w.Code, w.Body.String())
	}
	if w := putChunk(t, uploadID, testUserID, 0, "67890"); w.Code != http.StatusConflict {
		t.Fatalf("offset mismatch: expected 409, got %d: %s", w.Code, w.Body.String())
	}
}

func TestChunkedChatUploadRejectsChunkLongerThanDeclared(t *testing.T) {
	store := &mockStorage{}
	origStorage := testHandler.Storage
	testHandler.Storage = store
	t.Cleanup(func() { testHandler.Storage = origStorage })

	uploadID := initChunkedUpload(t, 5)
	if w := putChunk(t, uploadID, testUserID, 0, "1234567890"); w.Code != http.StatusBadRequest {
		t.Fatalf("oversize chunk: expected 400, got %d: %s", w.Code, w.Body.String())
	}
	// The failed chunk drops the session, so a retry cannot resume it.
	if w := putChunk(t, uploadID, testUserID, 0, "12345"); w.Code != http.StatusNotFound {
		t.Fatalf("chunk after failed chunk: expected 404, got %d: %s", w.Code, w.Body.String())
	}
}

func TestChunkedChatUploadIsScopedToItsUser(t *testing.T) {
	store := &mockStorage{}
	origStorage := testHandler.Storage
	testHandler.Storage = store
	t.Cleanup(func() { testHandler.Storage = origStorage })

	uploadID := initChunkedUpload(t, 5)
	// A second workspace member passes the membership gate but still must not
	// see or finish another member's upload.
	otherUser := dbfx.User(t, "Chunk Other", "chunk-other@multica.ai")
	dbfx.Member(t, testWorkspaceID, otherUser, "member")
	if w := putChunk(t, uploadID, otherUser, 0, "hello"); w.Code != http.StatusNotFound {
		t.Fatalf("foreign chunk: expected 404, got %d: %s", w.Code, w.Body.String())
	}
	if w := completeChunkedUpload(t, uploadID, otherUser); w.Code != http.StatusNotFound {
		t.Fatalf("foreign complete: expected 404, got %d: %s", w.Code, w.Body.String())
	}
}
