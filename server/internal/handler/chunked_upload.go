package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// Chunking keeps each request below the edge proxy's body limit. Staging is
// process-local; zbs_chat_upload_route.go forwards requests to the owner.
const (
	maxChatAttachmentSize = 500 << 20
	chatUploadChunkSize   = 8 << 20
	chatUploadTTL         = 30 * time.Minute
	// Open sessions each hold a staging file of up to maxChatAttachmentSize,
	// so the server-wide cap bounds worst-case staging disk usage.
	maxChatUploadsPerUser = 20
	maxChatUploadsTotal   = 64
)

type chatUpload struct {
	user, workspace, filename string
	size, received            int64
	createdAt                 time.Time // the TTL runs from here and is never extended
	mu                        sync.Mutex
	file                      *os.File // nil after completion, cancellation or expiry
	timer                     *time.Timer
}

type chatUploadStore struct {
	mu      sync.Mutex
	uploads map[string]*chatUpload
}

func (s *chatUploadStore) get(id, user, workspace string) *chatUpload {
	s.mu.Lock()
	defer s.mu.Unlock()
	u := s.uploads[id]
	if u == nil || u.user != user || u.workspace != workspace {
		return nil
	}
	return u
}

// slotWait reports whether user has no free upload slot at now and, if so, how
// long until the earliest open session expires. Requires s.mu.
func (s *chatUploadStore) slotWait(user string, now time.Time) (time.Duration, bool) {
	userOpen := 0
	var userFirst, anyFirst time.Time
	for _, u := range s.uploads {
		expires := u.createdAt.Add(chatUploadTTL)
		if anyFirst.IsZero() || expires.Before(anyFirst) {
			anyFirst = expires
		}
		if u.user == user {
			userOpen++
			if userFirst.IsZero() || expires.Before(userFirst) {
				userFirst = expires
			}
		}
	}
	var first time.Time
	switch {
	case userOpen >= maxChatUploadsPerUser:
		first = userFirst
	case len(s.uploads) >= maxChatUploadsTotal:
		first = anyFirst
	default:
		return 0, false
	}
	return max(first.Sub(now), time.Second), true
}

// finish requires u.mu. Close the staging file before releasing the slot.
func (s *chatUploadStore) finish(id string, u *chatUpload) {
	if u.file == nil {
		return
	}
	u.timer.Stop()
	_ = u.file.Close()
	_ = os.Remove(u.file.Name())
	u.file = nil
	s.mu.Lock()
	delete(s.uploads, id)
	s.mu.Unlock()
}

func (h *Handler) chatUploadScope(w http.ResponseWriter, r *http.Request) (user, workspace string, ok bool) {
	user, ok = requireUserID(w, r)
	if !ok {
		return "", "", false
	}
	workspace = h.resolveWorkspaceID(r)
	if workspace == "" {
		writeError(w, http.StatusBadRequest, "chat uploads require a workspace")
		return "", "", false
	}
	if _, err := h.getWorkspaceMember(r.Context(), user, workspace); err != nil {
		writeError(w, http.StatusForbidden, "not a member of this workspace")
		return "", "", false
	}
	return user, workspace, true
}

func (h *Handler) InitChunkedUpload(w http.ResponseWriter, r *http.Request) {
	if _, ok := h.Storage.(sourceContextStreamUploader); !ok {
		writeFeatureDisabled(w, "file_upload_not_configured", "streaming upload not configured")
		return
	}
	user, workspace, ok := h.chatUploadScope(w, r)
	if !ok {
		return
	}
	var req struct {
		Filename string `json:"filename"`
		Size     int64  `json:"size"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&req); err != nil ||
		strings.TrimSpace(req.Filename) == "" || len(req.Filename) > 255 || req.Size <= 0 {
		writeError(w, http.StatusBadRequest, "invalid upload metadata")
		return
	}
	if req.Size > maxChatAttachmentSize {
		writeError(w, http.StatusRequestEntityTooLarge, "file exceeds 500 MB limit")
		return
	}

	s := h.chatUploads
	s.mu.Lock()
	defer s.mu.Unlock()
	if wait, full := s.slotWait(user, time.Now()); full {
		// Abandoned sessions only release at their TTL, so say when.
		minutes := int(math.Ceil(wait.Minutes()))
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
		writeError(w, http.StatusTooManyRequests, fmt.Sprintf(
			"too many chat uploads in progress; a slot frees up in about %d minute(s), or when an upload finishes or is cancelled", minutes))
		return
	}
	file, err := os.CreateTemp("", "multica-chat-upload-*")
	if err != nil {
		slog.Error("create chat upload staging file", "error", err)
		writeError(w, http.StatusInternalServerError, "upload failed")
		return
	}
	// On Unix, unlink now so a server restart also reclaims staged bytes.
	// On platforms that cannot unlink an open file, finish removes it instead.
	_ = os.Remove(file.Name())
	id := uuid.NewString()
	u := &chatUpload{user: user, workspace: workspace, filename: req.Filename, size: req.Size, createdAt: time.Now(), file: file}
	u.timer = time.AfterFunc(chatUploadTTL, func() {
		u.mu.Lock()
		defer u.mu.Unlock()
		s.finish(id, u)
	})
	if err := h.publishChatUpload(r.Context(), id); err != nil {
		slog.Error("publish chat upload", "error", err)
		u.timer.Stop()
		_ = file.Close()
		writeError(w, http.StatusInternalServerError, "upload failed")
		return
	}
	s.uploads[id] = u
	writeJSON(w, http.StatusCreated, map[string]string{"upload_id": id})
}

// withChatUpload serializes writes, completion and cleanup on the staging file.
func (h *Handler) withChatUpload(w http.ResponseWriter, r *http.Request, f func(string, *chatUpload)) {
	if h.forwardChatUpload(w, r) {
		return
	}
	user, workspace, ok := h.chatUploadScope(w, r)
	if !ok {
		return
	}
	id := chi.URLParam(r, "id")
	u := h.chatUploads.get(id, user, workspace)
	if u == nil {
		writeError(w, http.StatusNotFound, "upload not found")
		return
	}
	if !u.mu.TryLock() {
		writeError(w, http.StatusConflict, "upload request in progress")
		return
	}
	defer u.mu.Unlock()
	if u.file == nil {
		writeError(w, http.StatusNotFound, "upload not found")
		return
	}
	f(id, u)
}

func (h *Handler) PutChunk(w http.ResponseWriter, r *http.Request) {
	h.withChatUpload(w, r, func(id string, u *chatUpload) {
		offset, err := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
		if err != nil || offset != u.received || offset >= u.size {
			writeError(w, http.StatusConflict, "unexpected chunk offset")
			return
		}
		// The final chunk is usually shorter than chatUploadChunkSize; the
		// declared total size is enforced on completion, not per chunk.
		limit := min(int64(chatUploadChunkSize), u.size-offset)
		n, err := io.Copy(u.file, http.MaxBytesReader(w, r.Body, limit))
		if err != nil {
			// A body longer than the declared remaining size already wrote
			// bytes into the staging file; drop the session instead of
			// trying to resume from a half-written chunk.
			h.chatUploads.finish(id, u)
			writeError(w, http.StatusBadRequest, "invalid chunk body")
			return
		}
		if n == 0 {
			writeError(w, http.StatusBadRequest, "empty chunk")
			return
		}
		u.received += n
		w.WriteHeader(http.StatusNoContent)
	})
}

func (h *Handler) CompleteChunkedUpload(w http.ResponseWriter, r *http.Request) {
	h.withChatUpload(w, r, func(id string, u *chatUpload) {
		if u.received != u.size {
			writeError(w, http.StatusConflict, "upload incomplete")
			return
		}
		defer h.chatUploads.finish(id, u)
		if err := h.storeChatDraftAttachment(w, r, u); err != nil {
			slog.Error("failed to finalize chat upload", "error", err)
			writeError(w, http.StatusInternalServerError, "upload failed")
		}
	})
}

func (h *Handler) storeChatDraftAttachment(w http.ResponseWriter, r *http.Request, u *chatUpload) error {
	var buf [512]byte
	n, err := u.file.ReadAt(buf[:], 0)
	if err != nil && err != io.EOF {
		return err
	}
	contentType := http.DetectContentType(buf[:n])
	ext := path.Ext(u.filename)
	if ct, ok := extContentTypes[strings.ToLower(ext)]; ok {
		contentType = ct
	}
	id, err := uuid.NewV7()
	if err != nil {
		return err
	}
	key := "workspaces/" + u.workspace + "/" + id.String() + ext
	streamer := h.Storage.(sourceContextStreamUploader)
	url, err := streamer.UploadStream(r.Context(), key, io.NewSectionReader(u.file, 0, u.size), u.size, contentType, u.filename)
	if err != nil {
		return err
	}
	// Like the single-shot chat composer path, this is an unbound attachment
	// until sendChatMessage binds it to the selected or newly created session.
	att, err := h.Queries.CreateAttachment(r.Context(), db.CreateAttachmentParams{
		ID: pgtype.UUID{Bytes: id, Valid: true}, WorkspaceID: parseUUID(u.workspace),
		UploaderType: "member", UploaderID: parseUUID(u.user), Filename: u.filename,
		Url: url, ContentType: contentType, SizeBytes: u.size,
	})
	if err != nil {
		h.Storage.Delete(context.WithoutCancel(r.Context()), key)
		return err
	}
	writeJSON(w, http.StatusOK, h.attachmentToResponse(att.Attachment(), attachmentURLModeFromRequest(r)))
	return nil
}

func (h *Handler) AbortChunkedUpload(w http.ResponseWriter, r *http.Request) {
	h.withChatUpload(w, r, func(id string, u *chatUpload) {
		h.chatUploads.finish(id, u)
		w.WriteHeader(http.StatusNoContent)
	})
}
