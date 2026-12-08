package zbs

import "github.com/multica-ai/multica/server/internal/handler"

// Handler owns fork HTTP endpoints; the upstream handler remains the shared dependency container.
type Handler struct{ *handler.Handler }

func New(h *handler.Handler) *Handler { return &Handler{Handler: h} }
