package handler

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/redis/go-redis/v9"
)

// A chunked upload is staged on the disk of the instance that opened it. With
// several instances, the others forward the later requests to that one.

const (
	chatUploadOwnerKey  = "zbs:chatupload:"
	chatUploadForwarded = "X-Multica-Upload-Forwarded"
)

// chatUploadRoute is nil when a single instance serves every request.
type chatUploadRoute struct {
	rdb  redis.UniversalClient
	self string // how the other instances reach this one
}

// ShareChatUploads lets several instances serve one upload. MULTICA_INSTANCE_URL
// overrides the address derived from the host name and PORT.
func (h *Handler) ShareChatUploads(rdb redis.UniversalClient) {
	if rdb == nil {
		return
	}
	self := os.Getenv("MULTICA_INSTANCE_URL")
	if self == "" {
		self = instanceURL()
	}
	if self == "" {
		slog.Error("chat uploads: no address for this instance; set MULTICA_INSTANCE_URL")
		return
	}
	h.chatUploadRoute = &chatUploadRoute{rdb: rdb, self: self}
}

func instanceURL() string {
	host, err := os.Hostname()
	if err != nil {
		return ""
	}
	addrs, err := net.LookupHost(host)
	if err != nil {
		return ""
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	for _, addr := range addrs {
		if ip := net.ParseIP(addr); ip != nil && !ip.IsLoopback() && !ip.IsLinkLocalUnicast() {
			return "http://" + net.JoinHostPort(addr, port)
		}
	}
	return ""
}

func (h *Handler) publishChatUpload(ctx context.Context, id string) error {
	if h.chatUploadRoute == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return h.chatUploadRoute.rdb.Set(ctx, chatUploadOwnerKey+id, h.chatUploadRoute.self, chatUploadTTL).Err()
}

// forwardChatUpload hands the request to the instance that holds the upload and
// reports whether it answered. The owner authenticates and authorizes it again.
func (h *Handler) forwardChatUpload(w http.ResponseWriter, r *http.Request) bool {
	route := h.chatUploadRoute
	id := chi.URLParam(r, "id")
	if route == nil || r.Header.Get(chatUploadForwarded) != "" || h.chatUploads.has(id) {
		return false
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	owner, err := route.rdb.Get(ctx, chatUploadOwnerKey+id).Result()
	if err != nil || owner == route.self {
		return false
	}
	target, err := url.Parse(owner)
	if err != nil {
		return false
	}
	(&httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(target)
			p.Out.Host = p.In.Host
			p.Out.Header["X-Forwarded-For"] = p.In.Header["X-Forwarded-For"]
			p.SetXForwarded()
			p.Out.Header.Set(chatUploadForwarded, "1")
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			slog.Warn("chat uploads: owner unreachable", "error", err)
			writeError(w, http.StatusBadGateway, "upload server unavailable, please upload again")
		},
	}).ServeHTTP(w, r)
	return true
}

func (s *chatUploadStore) has(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.uploads[id] != nil
}
