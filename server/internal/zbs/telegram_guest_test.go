package zbs

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/util/secretbox"
	"github.com/multica-ai/multica/server/internal/zbs/zalo"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestTelegramGuestEndpointsDisabledWithoutService(t *testing.T) {
	h := New(&handler.Handler{})
	for name, handle := range map[string]http.HandlerFunc{
		"issue": h.IssueTelegramGuestInvite, "list invites": h.ListTelegramGuestInvites,
		"revoke invite": h.RevokeTelegramGuestInvite, "list guests": h.ListTelegramGuests,
		"revoke guest": h.RevokeTelegramGuest,
	} {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handle(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusForbidden)
			}
		})
	}
}

func TestTelegramGuestInviteResponseNeverExposesCodeHash(t *testing.T) {
	now := pgtype.Timestamptz{Time: time.Unix(1_700_000_000, 0), Valid: true}
	body, err := json.Marshal(guestInviteResponse(db.TelegramGuestInvite{
		ID: parseUUID("00000000-0000-0000-0000-000000000001"), Alias: "Lan",
		CodeHash: "secret-hash-value", CreatedAt: now, ExpiresAt: now,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), "secret-hash-value") || strings.Contains(string(body), "code_hash") {
		t.Fatalf("invite response leaked hash: %s", body)
	}
}

// TestRevokeGuestCancelsAdmittedRuns covers the revoke half of the guest
// fence for both channels: after the grant tombstone the guest's non-terminal
// runs up to the revoked generation are cancelled with a persisted reason,
// while a newer generation (fast re-pair), another guest, a member run and an
// already-terminal run are left alone. A second revoke is a no-op 204.
func TestRevokeGuestCancelsAdmittedRuns(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	box, err := secretbox.New(make([]byte, secretbox.KeySize))
	if err != nil {
		t.Fatalf("secretbox.New: %v", err)
	}

	for _, channel := range []string{"telegram", "zalo"} {
		t.Run(channel, func(t *testing.T) {
			var revoke http.HandlerFunc
			grantTable, idColumn := "zbs_telegram_guest_grant", "telegram_user_id"
			switch channel {
			case "telegram":
				install, err := telegram.NewInstallService(testHandler.Queries, testPool, box, nil)
				if err != nil {
					t.Fatalf("telegram.NewInstallService: %v", err)
				}
				prevInstall, prevGuests := testHandler.TelegramInstall, testHandler.TelegramGuests
				testHandler.TelegramInstall = install
				testHandler.TelegramGuests = telegram.NewGuestService(testHandler.Queries, testPool)
				t.Cleanup(func() { testHandler.TelegramInstall, testHandler.TelegramGuests = prevInstall, prevGuests })
				revoke = testZBSHandler.RevokeTelegramGuest
			case "zalo":
				install, err := zalo.NewInstallService(testHandler.Queries, testPool, box, nil)
				if err != nil {
					t.Fatalf("zalo.NewInstallService: %v", err)
				}
				prevInstall, prevGuests := testHandler.ZaloInstall, testHandler.ZaloGuests
				testHandler.ZaloInstall = install
				testHandler.ZaloGuests = zalo.NewGuestService(testHandler.Queries, testPool)
				t.Cleanup(func() { testHandler.ZaloInstall, testHandler.ZaloGuests = prevInstall, prevGuests })
				revoke = testZBSHandler.RevokeZaloGuest
				grantTable, idColumn = "zbs_zalo_guest_grant", "zalo_user_id"
			}

			suffix := uuid.NewString()[:8]
			runtimeID := dbfx.Runtime(t, "guest-revoke-rt-"+suffix)
			agentID := dbfx.Agent(t, "guest-revoke-agent-"+suffix, runtimeID)
			installationID := dbfx.Insert(t, "channel_installation", testutil.Cols{
				"workspace_id":      testWorkspaceID,
				"agent_id":          agentID,
				"channel_type":      channel,
				"config":            testutil.Raw("'{}'::jsonb"),
				"installer_user_id": testUserID,
				"status":            "active",
			})
			shadowID := dbfx.User(t, "Guest "+suffix, "guest-"+suffix+"@shadow.multica.test", testutil.Cols{"zbs_is_shadow": true})
			otherShadowID := dbfx.User(t, "Other "+suffix, "other-"+suffix+"@shadow.multica.test", testutil.Cols{"zbs_is_shadow": true})
			for i, shadow := range []string{shadowID, otherShadowID} {
				dbfx.InsertNoID(t, grantTable, testutil.Cols{
					"installation_id":  installationID,
					"workspace_id":     testWorkspaceID,
					"agent_id":         agentID,
					idColumn:           fmt.Sprintf("ext-%s-%d", suffix, i),
					"shadow_user_id":   shadow,
					"alias":            "guest",
					"invite_id":        uuid.NewString(),
					"grant_generation": 2,
				}, "installation_id = $1 AND shadow_user_id = $2", installationID, shadow)
			}

			guestTask := func(status, shadow string, generation int64) string {
				over := testutil.Cols{"status": status, "runtime_id": runtimeID}
				switch status {
				case "running":
					over["dispatched_at"] = testutil.Raw("now()")
					over["started_at"] = testutil.Raw("now()")
				case "completed":
					over["completed_at"] = testutil.Raw("now()")
				}
				taskID := dbfx.Task(t, agentID, over)
				cols := testutil.Cols{
					"task_id":         taskID,
					"binding_id":      uuid.NewString(),
					"installation_id": installationID,
					"channel_type":    channel,
					"channel_chat_id": "chat-" + suffix,
					"chat_type":       "p2p",
					"route_revision":  1,
				}
				if shadow != "" {
					cols["zbs_guest_shadow_user_id"] = shadow
					cols["zbs_guest_grant_generation"] = generation
				}
				dbfx.InsertNoID(t, "channel_task_delivery", cols, "task_id = $1", taskID)
				return taskID
			}
			queuedCurrent := guestTask("queued", shadowID, 2)
			runningOld := guestTask("running", shadowID, 1)
			queuedNewer := guestTask("queued", shadowID, 3)
			otherGuest := guestTask("queued", otherShadowID, 2)
			memberRun := guestTask("queued", "", 0)
			completed := guestTask("completed", shadowID, 2)

			call := func() int {
				req := newRequest(http.MethodPost, "/", nil)
				req = withURLParams(req, "id", testWorkspaceID, "installationId", installationID, "shadowUserId", shadowID)
				rec := httptest.NewRecorder()
				revoke(rec, req)
				return rec.Code
			}
			type state struct{ status, reason string }
			read := func(taskID string) state {
				var s state
				dbfx.QueryRow(t, `SELECT status, COALESCE(failure_reason, '') FROM agent_task_queue WHERE id = $1`, taskID).
					Scan(&s.status, &s.reason)
				return s
			}
			want := map[string]state{
				queuedCurrent: {"cancelled", service.GuestAccessRevokedFailureReason},
				runningOld:    {"cancelled", service.GuestAccessRevokedFailureReason},
				queuedNewer:   {"queued", ""},
				otherGuest:    {"queued", ""},
				memberRun:     {"queued", ""},
				completed:     {"completed", ""},
			}
			names := map[string]string{
				queuedCurrent: "queued at revoked generation", runningOld: "running at older generation",
				queuedNewer: "queued at newer generation", otherGuest: "other guest",
				memberRun: "member run", completed: "completed run",
			}

			for attempt := 1; attempt <= 2; attempt++ {
				if code := call(); code != http.StatusNoContent {
					t.Fatalf("revoke attempt %d status = %d, want 204", attempt, code)
				}
				for taskID, w := range want {
					if got := read(taskID); got != w {
						t.Errorf("attempt %d %s: got %+v, want %+v", attempt, names[taskID], got, w)
					}
				}
			}
			var revokedAt *time.Time
			dbfx.QueryRow(t, `SELECT revoked_at FROM `+grantTable+` WHERE installation_id = $1 AND shadow_user_id = $2`,
				installationID, shadowID).Scan(&revokedAt)
			if revokedAt == nil {
				t.Fatal("grant was not tombstoned")
			}
		})
	}
}
