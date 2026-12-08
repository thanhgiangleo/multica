package zbs

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/zbs/zalo"
)

// Guest management must never be reachable with a machine credential: the
// router wraps the routes in RequireHumanActor and both owner helpers keep a
// backstop. The services are non-nil here so the backstop, not the
// feature-disabled branch, is what answers; a human request with no user id
// proceeds past it to the 401 of requireUserID.
func TestGuestManagementRejectsMachineCredentials(t *testing.T) {
	h := New(&handler.Handler{
		TelegramGuests: &telegram.GuestService{}, TelegramInstall: &telegram.InstallService{},
		ZaloGuests: &zalo.GuestService{}, ZaloInstall: &zalo.InstallService{},
	})
	endpoints := map[string]http.HandlerFunc{
		"telegram issue invite": h.IssueTelegramGuestInvite, "telegram list invites": h.ListTelegramGuestInvites,
		"telegram revoke invite": h.RevokeTelegramGuestInvite, "telegram list guests": h.ListTelegramGuests,
		"telegram revoke guest": h.RevokeTelegramGuest,
		"zalo issue invite":     h.IssueZaloGuestInvite, "zalo list invites": h.ListZaloGuestInvites,
		"zalo revoke invite": h.RevokeZaloGuestInvite, "zalo list guests": h.ListZaloGuests,
		"zalo revoke guest": h.RevokeZaloGuest,
	}
	for name, handle := range endpoints {
		for _, source := range []string{"task_token", "cloud_pat"} {
			t.Run(name+"/"+source, func(t *testing.T) {
				for label, check := range map[string]struct {
					serve   http.Handler
					message string
				}{
					"handler backstop": {handle, "human actors"},
					"router guard":     {handler.RequireHumanActor(handle), "only a person signed in to Multica"},
				} {
					req := httptest.NewRequest(http.MethodGet, "/", nil)
					req.Header.Set("X-Actor-Source", source)
					req.Header.Set("X-User-ID", "00000000-0000-0000-0000-000000000001")
					rec := httptest.NewRecorder()
					check.serve.ServeHTTP(rec, req)
					if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), check.message) {
						t.Fatalf("%s: status=%d body=%s, want 403 human-actor rejection", label, rec.Code, rec.Body.String())
					}
				}
			})
		}
		t.Run(name+"/human passes backstop", func(t *testing.T) {
			rec := httptest.NewRecorder()
			handle(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("human without user id: status=%d body=%s, want 401 past the backstop", rec.Code, rec.Body.String())
			}
		})
	}
}
