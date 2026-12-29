package zbs

import (
	"github.com/go-chi/chi/v5"
	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/middleware"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// Register mounts the fork's workspace HTTP routes inside the existing Auth
// and workspace route group. Keep member, administrator, and human gates here.
func Register(r chi.Router, h *Handler, queries *db.Queries) {
	r.Group(func(r chi.Router) {
		r.Use(middleware.RequireWorkspaceMemberFromURL(queries, "id"))
		r.Post("/gateway-daily-reports/deliver", h.DeliverGatewayDailyReport)
		r.With(handler.RequireHumanActor).Get("/zbs/vpn-monitor", h.GetVPNMonitor)
		r.Group(func(r chi.Router) {
			r.Use(handler.RequireHumanActor, requireWorkflowViewer)
			r.Get("/zbs/workflows", h.ListWorkflowProjects)
			r.Get("/zbs/workflows/{projectId}", h.GetWorkflow)
			r.Get("/zbs/issues/{issueId}/task-models", h.ListWorkflowTaskModels)
			r.With(middleware.RequireWorkspaceRoleFromURL(queries, "id", "owner", "admin")).
				Put("/zbs/workflows/{projectId}", h.SaveWorkflow)
		})
		r.Group(func(r chi.Router) {
			r.Use(handler.RequireHumanActor)
			r.Put("/gateway-daily-reports/rule", h.ConfigureGatewayDailyRule)
			r.Get("/gateway-daily-reports/rule", h.GetGatewayDailyRule)
			r.Get("/telegram/installations/{installationId}/guest-invites", h.ListTelegramGuestInvites)
			r.Post("/telegram/installations/{installationId}/guest-invites", h.IssueTelegramGuestInvite)
			r.Delete("/telegram/installations/{installationId}/guest-invites/{inviteId}", h.RevokeTelegramGuestInvite)
			r.Get("/telegram/installations/{installationId}/guests", h.ListTelegramGuests)
			r.Delete("/telegram/installations/{installationId}/guests/{shadowUserId}", h.RevokeTelegramGuest)
		})
		r.Get("/zalo/installations", h.ListZaloInstallations)
		r.Group(func(r chi.Router) {
			r.Use(handler.RequireHumanActor)
			r.Get("/zalo/installations/{installationId}/guest-invites", h.ListZaloGuestInvites)
			r.Post("/zalo/installations/{installationId}/guest-invites", h.IssueZaloGuestInvite)
			r.Delete("/zalo/installations/{installationId}/guest-invites/{inviteId}", h.RevokeZaloGuestInvite)
			r.Get("/zalo/installations/{installationId}/guests", h.ListZaloGuests)
			r.Delete("/zalo/installations/{installationId}/guests/{shadowUserId}", h.RevokeZaloGuest)
			r.Put("/zalo/installations/{installationId}/share-link", h.SetZaloShareLink)
		})
	})
	r.Group(func(r chi.Router) {
		r.Use(middleware.RequireWorkspaceRoleFromURL(queries, "id", "owner", "admin"))
		r.Delete("/zalo/installations/{installationId}", h.RevokeZaloInstallation)
		r.Post("/zalo/install", h.RegisterZaloBot)
	})
}
