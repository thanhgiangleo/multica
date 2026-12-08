package zbs

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/util/secretbox"
	"github.com/multica-ai/multica/server/internal/zbs/zalo"
)

// Guests follow the agent invocation policy as ordinary members, so an owner
// can only invite guests to an agent shared with the whole workspace. Private
// agents and agents shared with selected members refuse with a coded 409.
func TestIssueGuestInviteFollowsAgentInvocationPolicy(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	box, err := secretbox.New(make([]byte, secretbox.KeySize))
	if err != nil {
		t.Fatalf("secretbox.New: %v", err)
	}

	for _, channel := range []string{"telegram", "zalo"} {
		t.Run(channel, func(t *testing.T) {
			var issue http.HandlerFunc
			config := `'{}'::jsonb`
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
				issue = testZBSHandler.IssueTelegramGuestInvite
				config = `'{"bot_username":"policy_test_bot"}'::jsonb`
			case "zalo":
				install, err := zalo.NewInstallService(testHandler.Queries, testPool, box, nil)
				if err != nil {
					t.Fatalf("zalo.NewInstallService: %v", err)
				}
				prevInstall, prevGuests := testHandler.ZaloInstall, testHandler.ZaloGuests
				testHandler.ZaloInstall = install
				testHandler.ZaloGuests = zalo.NewGuestService(testHandler.Queries, testPool)
				t.Cleanup(func() { testHandler.ZaloInstall, testHandler.ZaloGuests = prevInstall, prevGuests })
				issue = testZBSHandler.IssueZaloGuestInvite
			}

			suffix := uuid.NewString()[:8]
			runtimeID := dbfx.Runtime(t, "guest-policy-rt-"+channel+"-"+suffix)
			agentID := dbfx.Agent(t, "guest-policy-agent-"+channel+"-"+suffix, runtimeID)
			installationID := dbfx.Insert(t, "channel_installation", testutil.Cols{
				"workspace_id":      testWorkspaceID,
				"agent_id":          agentID,
				"channel_type":      channel,
				"config":            testutil.Raw(config),
				"installer_user_id": testUserID,
				"status":            "active",
			})

			call := func() (int, string) {
				req := newRequest(http.MethodPost, "/", map[string]any{"alias": "Client"})
				req = withURLParams(req, "id", testWorkspaceID, "installationId", installationID)
				rec := httptest.NewRecorder()
				issue(rec, req)
				var body struct {
					Code string `json:"code"`
				}
				_ = json.Unmarshal(rec.Body.Bytes(), &body)
				return rec.Code, body.Code
			}

			// Private (the fixture default): refused.
			if status, code := call(); status != http.StatusConflict || code != "agent_not_shared_with_workspace" {
				t.Fatalf("private agent: status=%d code=%q, want 409 agent_not_shared_with_workspace", status, code)
			}

			// Shared with a selected member only: still refused.
			dbfx.Exec(t, `UPDATE agent SET permission_mode = 'public_to' WHERE id = $1`, agentID)
			dbfx.Exec(t, `INSERT INTO agent_invocation_target (agent_id, target_type, target_id) VALUES ($1, 'member', $2)`, agentID, testUserID)
			dbfx.Cleanup(t, `DELETE FROM agent_invocation_target WHERE agent_id = $1`, agentID)
			if status, code := call(); status != http.StatusConflict || code != "agent_not_shared_with_workspace" {
				t.Fatalf("member-only agent: status=%d code=%q, want 409 agent_not_shared_with_workspace", status, code)
			}

			// Shared with the whole workspace: the invite is issued.
			dbfx.Exec(t, `INSERT INTO agent_invocation_target (agent_id, target_type, target_id) VALUES ($1, 'workspace', $2)`, agentID, testWorkspaceID)
			if status, _ := call(); status != http.StatusCreated {
				t.Fatalf("workspace-shared agent: status=%d, want 201", status)
			}
			dbfx.Cleanup(t, `DELETE FROM zbs_`+channel+`_guest_invite WHERE installation_id = $1`, installationID)
		})
	}
}

// An invite issued while the agent was shared must not pair a guest after the
// owner narrows the agent: the guest would be paired but silently ignored.
// Redemption refuses and leaves the invite unconsumed, so it works again once
// the agent is shared with the workspace.
func TestRedeemGuestInviteFollowsAgentInvocationPolicy(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	ctx := context.Background()
	for _, channel := range []string{"telegram", "zalo"} {
		t.Run(channel, func(t *testing.T) {
			suffix := uuid.NewString()[:8]
			runtimeID := dbfx.Runtime(t, "guest-redeem-rt-"+channel+"-"+suffix)
			agentID := dbfx.Agent(t, "guest-redeem-agent-"+channel+"-"+suffix, runtimeID)
			installationID := dbfx.Insert(t, "channel_installation", testutil.Cols{
				"workspace_id":      testWorkspaceID,
				"agent_id":          agentID,
				"channel_type":      channel,
				"config":            testutil.Raw(`'{}'::jsonb`),
				"installer_user_id": testUserID,
				"status":            "active",
			})
			dbfx.Exec(t, `UPDATE agent SET permission_mode = 'public_to' WHERE id = $1`, agentID)
			dbfx.Exec(t, `INSERT INTO agent_invocation_target (agent_id, target_type, target_id) VALUES ($1, 'workspace', $2)`, agentID, testWorkspaceID)
			dbfx.Cleanup(t, `DELETE FROM agent_invocation_target WHERE agent_id = $1`, agentID)
			dbfx.Cleanup(t, `DELETE FROM zbs_`+channel+`_guest_invite WHERE installation_id = $1`, installationID)
			dbfx.Cleanup(t, `DELETE FROM "user" WHERE id IN (SELECT shadow_user_id FROM zbs_`+channel+`_guest_grant WHERE installation_id = $1)`, installationID)
			dbfx.Cleanup(t, `DELETE FROM zbs_`+channel+`_guest_grant WHERE installation_id = $1`, installationID)

			inst, owner := util.MustParseUUID(installationID), util.MustParseUUID(testUserID)
			var code string
			var redeem func() error
			var notShared error
			switch channel {
			case "telegram":
				svc := telegram.NewGuestService(testHandler.Queries, testPool)
				invite, err := svc.Issue(ctx, inst, owner, "Client")
				if err != nil {
					t.Fatalf("issue: %v", err)
				}
				code, notShared = invite.Code, telegram.ErrGuestAgentNotShared
				redeem = func() error { _, err := svc.Redeem(ctx, inst, "tg-"+suffix, code, "Client"); return err }
			case "zalo":
				svc := zalo.NewGuestService(testHandler.Queries, testPool)
				invite, err := svc.Issue(ctx, inst, owner, "Client")
				if err != nil {
					t.Fatalf("issue: %v", err)
				}
				code, notShared = invite.Code, zalo.ErrGuestAgentNotShared
				redeem = func() error { _, err := svc.Redeem(ctx, inst, "zl-"+suffix, code, "Client"); return err }
			}

			dbfx.Exec(t, `UPDATE agent SET permission_mode = 'private' WHERE id = $1`, agentID)
			if err := redeem(); !errors.Is(err, notShared) {
				t.Fatalf("redeem on private agent: err = %v, want not-shared", err)
			}
			if n := dbfx.Count(t, `SELECT count(*) FROM zbs_`+channel+`_guest_invite WHERE installation_id = $1 AND consumed_at IS NULL`, installationID); n != 1 {
				t.Fatalf("refused redemption consumed the invite (unconsumed=%d)", n)
			}
			dbfx.Exec(t, `UPDATE agent SET permission_mode = 'public_to' WHERE id = $1`, agentID)
			if err := redeem(); err != nil {
				t.Fatalf("redeem after sharing again: %v", err)
			}
		})
	}
}
