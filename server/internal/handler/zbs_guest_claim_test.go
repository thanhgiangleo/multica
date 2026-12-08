package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/pkg/taskfailure"
)

// A guest task is delivered only while the grant generation snapshotted on its
// channel delivery is still the active one. A re-paired or revoked grant fails
// the claimed task before the daemon sees it.
func TestClaimTaskFencesGuestGrant(t *testing.T) {
	if testHandler == nil || testPool == nil {
		t.Skip("database not available")
	}
	ctx := context.Background()

	for _, tc := range []struct {
		name            string
		taskGeneration  int64
		wantGuestDenied bool
	}{
		{"current grant generation is delivered", 2, false},
		{"superseded grant generation is refused", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			suffix := uuid.NewString()[:8]
			agentID, runtimeID, daemonID := createRuntimeGuardAgent(t, ctx)
			issueID := dbfx.Issue(t, "Guest claim fence "+suffix)
			installationID := dbfx.Insert(t, "channel_installation", testutil.Cols{
				"workspace_id":      testWorkspaceID,
				"agent_id":          agentID,
				"channel_type":      "telegram",
				"config":            testutil.Raw("'{}'::jsonb"),
				"installer_user_id": testUserID,
				"status":            "active",
			})
			shadowID := dbfx.User(t, "Guest claim "+suffix, "guest-claim-"+suffix+"@shadow.multica.test", testutil.Cols{"zbs_is_shadow": true})
			dbfx.InsertNoID(t, "zbs_telegram_guest_grant", testutil.Cols{
				"installation_id":  installationID,
				"workspace_id":     testWorkspaceID,
				"agent_id":         agentID,
				"telegram_user_id": "guest-claim-" + suffix,
				"shadow_user_id":   shadowID,
				"alias":            "guest",
				"invite_id":        uuid.NewString(),
				"grant_generation": 2,
			}, "installation_id = $1 AND shadow_user_id = $2", installationID, shadowID)
			taskID := seedQueuedIssueTask(t, ctx, agentID, runtimeID, issueID)
			dbfx.InsertNoID(t, "channel_task_delivery", testutil.Cols{
				"task_id":                    taskID,
				"binding_id":                 uuid.NewString(),
				"installation_id":            installationID,
				"channel_type":               "telegram",
				"channel_chat_id":            "chat-" + suffix,
				"chat_type":                  "p2p",
				"route_revision":             1,
				"zbs_guest_shadow_user_id":   shadowID,
				"zbs_guest_grant_generation": tc.taskGeneration,
			}, "task_id = $1", taskID)

			req := newDaemonTokenRequest(http.MethodPost, "/api/daemon/runtimes/"+runtimeID+"/claim", nil, testWorkspaceID, daemonID)
			rctx := chi.NewRouteContext()
			rctx.URLParams.Add("runtimeId", runtimeID)
			req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
			rec := httptest.NewRecorder()
			testHandler.ClaimTaskByRuntime(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("claim: status=%d body=%s", rec.Code, rec.Body.String())
			}
			var resp struct {
				Task *struct {
					ID string `json:"id"`
				} `json:"task"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode claim response: %v", err)
			}
			var status, failureReason string
			dbfx.QueryRow(t, `SELECT status, COALESCE(failure_reason, '') FROM agent_task_queue WHERE id = $1`, taskID).
				Scan(&status, &failureReason)

			if !tc.wantGuestDenied {
				if resp.Task == nil || resp.Task.ID != taskID || status != "dispatched" {
					t.Fatalf("active guest grant: task=%+v status=%q, want %s dispatched", resp.Task, status, taskID)
				}
				return
			}
			if resp.Task != nil {
				t.Fatalf("superseded guest grant was delivered: %+v", resp.Task)
			}
			if status != "failed" || failureReason != taskfailure.ReasonInvalidTaskIdentity.String() {
				t.Fatalf("task status=%q failure_reason=%q, want failed/%s", status, failureReason, taskfailure.ReasonInvalidTaskIdentity)
			}
		})
	}
}
