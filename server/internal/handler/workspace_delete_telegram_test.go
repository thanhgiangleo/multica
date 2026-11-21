package handler

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDeleteWorkspace_CleansTelegramDeliveriesAndRules(t *testing.T) {
	if testPool == nil {
		t.Skip("DATABASE_URL not set")
	}
	lockRollupSingleton(t)
	ctx := context.Background()
	type fixture struct{ workspaceID, ruleID string }
	fixtures := make([]fixture, 2)
	for i := range fixtures {
		slug := fmt.Sprintf("handler-delete-telegram-%d-%d", time.Now().UnixNano(), i)
		if err := testPool.QueryRow(ctx, `
INSERT INTO workspace (name, slug, description)
VALUES ('Telegram teardown test', $1, '') RETURNING id`, slug).Scan(&fixtures[i].workspaceID); err != nil {
			t.Fatalf("create workspace %d: %v", i, err)
		}
		f := &fixtures[i]
		t.Cleanup(func() {
			_, _ = testPool.Exec(context.Background(), `DELETE FROM zbs_telegram_issue_alert_delivery WHERE rule_id = $1`, f.ruleID)
			_, _ = testPool.Exec(context.Background(), `DELETE FROM zbs_telegram_issue_alert_rule WHERE workspace_id = $1`, f.workspaceID)
			_, _ = testPool.Exec(context.Background(), `DELETE FROM zbs_gateway_daily_telegram_delivery WHERE workspace_id = $1`, f.workspaceID)
			_, _ = testPool.Exec(context.Background(), `DELETE FROM zbs_gateway_daily_telegram_rule WHERE workspace_id = $1`, f.workspaceID)
			_, _ = testPool.Exec(context.Background(), `DELETE FROM workspace WHERE id = $1`, f.workspaceID)
		})
		if _, err := testPool.Exec(ctx, `INSERT INTO member (workspace_id, user_id, role) VALUES ($1, $2, 'owner')`, f.workspaceID, testUserID); err != nil {
			t.Fatalf("create member %d: %v", i, err)
		}
		if err := testPool.QueryRow(ctx, `
INSERT INTO zbs_telegram_issue_alert_rule
(id, workspace_id, agent_id, installation_id, recipient_user_id, telegram_bot_id, telegram_chat_id)
VALUES (gen_random_uuid(), $1, gen_random_uuid(), gen_random_uuid(), $2, 'bot', 'chat')
RETURNING id`, f.workspaceID, testUserID).Scan(&f.ruleID); err != nil {
			t.Fatalf("create issue alert rule %d: %v", i, err)
		}
		if _, err := testPool.Exec(ctx, `
INSERT INTO zbs_telegram_issue_alert_delivery (rule_id, activity_key, occurred_at)
VALUES ($1, 'activity', now())`, f.ruleID); err != nil {
			t.Fatalf("create issue alert delivery %d: %v", i, err)
		}
		if _, err := testPool.Exec(ctx, `
INSERT INTO zbs_gateway_daily_telegram_rule
(workspace_id, owner_user_id, agent_id, installation_id, telegram_bot_id, telegram_chat_id)
VALUES ($1, $2, gen_random_uuid(), gen_random_uuid(), 'bot', 'chat')`, f.workspaceID, testUserID); err != nil {
			t.Fatalf("create daily rule %d: %v", i, err)
		}
		if _, err := testPool.Exec(ctx, `
INSERT INTO zbs_gateway_daily_telegram_delivery
(workspace_id, request_id, issue_id, cutoff, content_sha256, status)
VALUES ($1, gen_random_uuid(), gen_random_uuid(), CURRENT_DATE, 'sha256', 'sent')`, f.workspaceID); err != nil {
			t.Fatalf("create daily delivery %d: %v", i, err)
		}
	}

	deleted, kept := fixtures[0], fixtures[1]
	w := httptest.NewRecorder()
	req := withURLParam(newRequest("DELETE", "/api/workspaces/"+deleted.workspaceID, nil), "id", deleted.workspaceID)
	testHandler.DeleteWorkspace(w, req)
	if w.Code != http.StatusNoContent {
		t.Fatalf("delete workspace = %d, want 204: %s", w.Code, w.Body.String())
	}
	for _, tc := range []struct {
		name, query         string
		deletedKey, keptKey string
	}{
		{"issue alert deliveries", `SELECT count(*) FROM zbs_telegram_issue_alert_delivery WHERE rule_id = $1`, deleted.ruleID, kept.ruleID},
		{"issue alert rules", `SELECT count(*) FROM zbs_telegram_issue_alert_rule WHERE id = $1`, deleted.ruleID, kept.ruleID},
		{"daily deliveries", `SELECT count(*) FROM zbs_gateway_daily_telegram_delivery WHERE workspace_id = $1`, deleted.workspaceID, kept.workspaceID},
		{"daily rules", `SELECT count(*) FROM zbs_gateway_daily_telegram_rule WHERE workspace_id = $1`, deleted.workspaceID, kept.workspaceID},
	} {
		var deletedCount, keptCount int
		if err := testPool.QueryRow(ctx, tc.query, tc.deletedKey).Scan(&deletedCount); err != nil {
			t.Fatalf("count deleted %s: %v", tc.name, err)
		}
		if err := testPool.QueryRow(ctx, tc.query, tc.keptKey).Scan(&keptCount); err != nil {
			t.Fatalf("count retained %s: %v", tc.name, err)
		}
		if deletedCount != 0 || keptCount != 1 {
			t.Errorf("%s: deleted rows = %d, retained rows = %d; want 0, 1", tc.name, deletedCount, keptCount)
		}
	}
}
