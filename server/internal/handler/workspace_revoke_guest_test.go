package handler

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/util"
)

// A departing agent owner takes their guests with them: active grants and open
// invites on the agents they own are tombstoned with the member removal, and
// queued guest runs are cancelled. Guests of agents owned by someone else, and
// the shadow users themselves, are untouched.
func TestRevokeMemberRevokesGuestAccessOfOwnedAgents(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	ctx := context.Background()
	suffix := uuid.NewString()[:8]

	ownerID := dbfx.User(t, "Owner "+suffix, "owner-"+suffix+"@multica.test", nil)
	dbfx.Exec(t, `INSERT INTO member (workspace_id, user_id, role) VALUES ($1, $2, 'member')`, testWorkspaceID, ownerID)
	dbfx.Cleanup(t, `DELETE FROM member WHERE workspace_id = $1 AND user_id = $2`, testWorkspaceID, ownerID)
	var memberRowID string
	dbfx.QueryRow(t, `SELECT id FROM member WHERE workspace_id = $1 AND user_id = $2`, testWorkspaceID, ownerID).Scan(&memberRowID)

	// The runtime belongs to the test user, so the departing owner's agent is
	// not archived by the runtime revocation: only the guest rule applies.
	runtimeID := dbfx.Runtime(t, "owner-left-rt-"+suffix)
	ownedAgent := dbfx.Agent(t, "owner-left-agent-"+suffix, runtimeID)
	dbfx.Exec(t, `UPDATE agent SET owner_id = $1 WHERE id = $2`, ownerID, ownedAgent)
	otherAgent := dbfx.Agent(t, "other-agent-"+suffix, runtimeID)

	for _, channel := range []string{"telegram", "zalo"} {
		t.Run(channel, func(t *testing.T) {
			grantTable, inviteTable, idColumn := "zbs_"+channel+"_guest_grant", "zbs_"+channel+"_guest_invite", channel+"_user_id"
			install := func(agentID string) string {
				return dbfx.Insert(t, "channel_installation", testutil.Cols{
					"workspace_id":      testWorkspaceID,
					"agent_id":          agentID,
					"channel_type":      channel,
					"config":            testutil.Raw("'{}'::jsonb"),
					"installer_user_id": testUserID,
					"status":            "active",
				})
			}
			grant := func(installationID, agentID string, n int) string {
				shadowID := dbfx.User(t, fmt.Sprintf("Guest %s %d", suffix, n),
					fmt.Sprintf("guest-%s-%s-%d@shadow.multica.test", channel, suffix, n), testutil.Cols{"zbs_is_shadow": true})
				dbfx.InsertNoID(t, grantTable, testutil.Cols{
					"installation_id": installationID,
					"workspace_id":    testWorkspaceID,
					"agent_id":        agentID,
					idColumn:          fmt.Sprintf("ext-%s-%d", suffix, n),
					"shadow_user_id":  shadowID,
					"alias":           "guest",
					"invite_id":       uuid.NewString(),
				}, "installation_id = $1 AND shadow_user_id = $2", installationID, shadowID)
				return shadowID
			}
			invite := func(installationID, agentID string) string {
				return dbfx.Insert(t, inviteTable, testutil.Cols{
					"id":                uuid.NewString(),
					"workspace_id":      testWorkspaceID,
					"installation_id":   installationID,
					"agent_id":          agentID,
					"code_hash":         uuid.NewString(),
					"issued_by_user_id": testUserID,
					"alias":             "Guest",
					"expires_at":        testutil.Raw("now() + interval '1 hour'"),
				})
			}

			ownedInst, otherInst := install(ownedAgent), install(otherAgent)
			ownedGuest := grant(ownedInst, ownedAgent, 1)
			otherGuest := grant(otherInst, otherAgent, 2)
			ownedInvite, otherInvite := invite(ownedInst, ownedAgent), invite(otherInst, otherAgent)

			taskID := dbfx.Task(t, ownedAgent, testutil.Cols{"status": "queued", "runtime_id": runtimeID})
			dbfx.InsertNoID(t, "channel_task_delivery", testutil.Cols{
				"task_id":                    taskID,
				"binding_id":                 uuid.NewString(),
				"installation_id":            ownedInst,
				"channel_type":               channel,
				"channel_chat_id":            "chat-" + suffix,
				"chat_type":                  "p2p",
				"route_revision":             1,
				"zbs_guest_shadow_user_id":   ownedGuest,
				"zbs_guest_grant_generation": 1,
			}, "task_id = $1", taskID)

			// Each subtest removes the member once; re-add it for the second channel.
			dbfx.Exec(t, `INSERT INTO member (id, workspace_id, user_id, role) VALUES ($1, $2, $3, 'member') ON CONFLICT DO NOTHING`,
				memberRowID, testWorkspaceID, ownerID)
			if _, err := testHandler.revokeAndRemoveMember(ctx,
				util.MustParseUUID(testWorkspaceID), util.MustParseUUID(ownerID),
				util.MustParseUUID(memberRowID), util.MustParseUUID(testUserID),
			); err != nil {
				t.Fatalf("revokeAndRemoveMember: %v", err)
			}

			revoked := func(table, where string, args ...any) bool {
				var isRevoked bool
				dbfx.QueryRow(t, `SELECT revoked_at IS NOT NULL FROM `+table+` WHERE `+where, args...).Scan(&isRevoked)
				return isRevoked
			}
			if !revoked(grantTable, "installation_id = $1 AND shadow_user_id = $2", ownedInst, ownedGuest) {
				t.Error("grant on the departing owner's agent must be revoked")
			}
			if revoked(grantTable, "installation_id = $1 AND shadow_user_id = $2", otherInst, otherGuest) {
				t.Error("grant on another owner's agent must stay active")
			}
			if !revoked(inviteTable, "id = $1", ownedInvite) {
				t.Error("open invite on the departing owner's agent must be revoked")
			}
			if revoked(inviteTable, "id = $1", otherInvite) {
				t.Error("open invite on another owner's agent must stay open")
			}
			var status, reason string
			dbfx.QueryRow(t, `SELECT status, COALESCE(failure_reason, '') FROM agent_task_queue WHERE id = $1`, taskID).Scan(&status, &reason)
			if status != "cancelled" || reason != service.GuestAccessRevokedFailureReason {
				t.Errorf("guest run = %s/%q, want cancelled/%q", status, reason, service.GuestAccessRevokedFailureReason)
			}
			var shadowKept bool
			dbfx.QueryRow(t, `SELECT zbs_is_shadow FROM "user" WHERE id = $1`, ownedGuest).Scan(&shadowKept)
			if !shadowKept {
				t.Error("shadow user must be retained")
			}
		})
	}
}
