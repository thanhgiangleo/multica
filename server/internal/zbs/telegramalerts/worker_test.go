package telegramalerts

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/testutil"
)

type recordingSender struct {
	texts []string
	err   error
}

func (s *recordingSender) Send(_ context.Context, _ json.RawMessage, chatID int64, text string) (int64, error) {
	if chatID != 902276034 {
		return 0, &telegram.IssueAlertError{Kind: "invalid-target"}
	}
	s.texts = append(s.texts, text)
	if s.err != nil {
		return 0, s.err
	}
	return int64(len(s.texts)), nil
}

func alertTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("MULTICA_ALERT_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MULTICA_ALERT_TEST_DATABASE_URL must point to an isolated managed test database")
	}
	parsed, err := url.Parse(dsn)
	if err != nil || !strings.HasPrefix(parsed.Path, "/multica_multica_alert_tests_") {
		t.Fatal("refusing database not named for the isolated alert test environment")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestWorkerTransitionsAndDelivery(t *testing.T) {
	pool := alertTestPool(t)
	f := testutil.New(pool, "", "")
	suffix := uuid.NewString()[:8]
	f.UserID = f.User(t, "Alert test", "alert-"+suffix+"@localhost")
	f.WorkspaceID = f.Workspace(t, "Alert test", "alert-"+suffix, testutil.Cols{"issue_prefix": "ALRT"})
	f.Member(t, f.WorkspaceID, f.UserID, "owner")
	source := f.Agent(t, "GitHub Release Watch", "")
	bot := f.Agent(t, "Telegram Slave", "")
	installation := f.Insert(t, "channel_installation", testutil.Cols{
		"workspace_id": f.WorkspaceID, "agent_id": bot, "channel_type": "telegram",
		"installer_user_id": f.UserID, "config": `{"app_id":"123456"}`,
	})
	binding := f.Insert(t, "channel_user_binding", testutil.Cols{
		"workspace_id": f.WorkspaceID, "multica_user_id": f.UserID, "installation_id": installation,
		"channel_type": "telegram", "channel_user_id": "902276034",
	})
	f.Insert(t, "channel_chat_session_binding", testutil.Cols{
		"chat_session_id": uuid.NewString(), "installation_id": installation,
		"channel_type": "telegram", "channel_chat_id": "902276034", "chat_type": "p2p",
	})
	issue := f.Issue(t, "private body must not reach Telegram", testutil.Cols{
		"assignee_type": "agent", "assignee_id": source, "status": "blocked",
	})
	rule := f.Insert(t, "zbs_telegram_issue_alert_rule", testutil.Cols{
		"id": uuid.NewString(), "workspace_id": f.WorkspaceID, "agent_id": source,
		"installation_id": installation, "recipient_user_id": f.UserID,
		"telegram_bot_id": "123456", "telegram_chat_id": "902276034", "enabled": true,
		"enabled_at": time.Now().Add(-time.Minute),
	})
	f.Cleanup(t, "DELETE FROM zbs_telegram_issue_alert_delivery WHERE rule_id = $1", rule)
	sender := &recordingSender{}
	worker, err := New(pool, sender, "https://example.com", slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	activity := func(from, to string, createdAt time.Time) string {
		return f.Insert(t, "activity_log", testutil.Cols{
			"workspace_id": f.WorkspaceID, "issue_id": issue, "action": "status_changed",
			"details": `{"from":"` + from + `","to":"` + to + `"}`, "created_at": createdAt,
		})
	}
	tick := func() {
		t.Helper()
		if err := worker.tick(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	status := func(key string) string {
		var result string
		f.QueryRow(t, "SELECT status FROM zbs_telegram_issue_alert_delivery WHERE rule_id=$1 AND activity_key=$2", rule, key).Scan(&result)
		return result
	}

	activity("in_progress", "blocked", time.Now().Add(-2*time.Minute)) // No retroactive alert.
	first := activity("in_progress", "blocked", time.Now())
	activity("blocked", "todo", time.Now())
	second := activity("todo", "blocked", time.Now())
	activity("blocked", "blocked", time.Now())
	tick()
	tick()
	if len(sender.texts) != 2 || status(first) != "sent" || status(second) != "sent" {
		t.Fatalf("expected two unique blocked transitions, sent=%d", len(sender.texts))
	}
	if f.Count(t, "SELECT count(*) FROM zbs_telegram_issue_alert_delivery WHERE rule_id=$1", rule) != 2 {
		t.Fatal("replayed, old, or non-transition activity generated an alert")
	}
	for _, text := range sender.texts {
		if strings.Contains(text, "private body") || !strings.Contains(text, "/issues/"+issue) || !strings.Contains(text, "ALRT-") {
			t.Fatalf("unsafe or malformed fixed message: %q", text)
		}
	}

	f.Exec(t, "UPDATE channel_installation SET config = '{\"app_id\":\"999999\"}' WHERE id=$1", installation)
	changedBot := activity("todo", "blocked", time.Now())
	tick()
	if len(sender.texts) != 2 || status(changedBot) != "pending" {
		t.Fatal("bot replacement redirected alert")
	}
	f.Exec(t, "UPDATE channel_installation SET config = '{\"app_id\":\"123456\"}' WHERE id=$1", installation)
	f.Exec(t, "UPDATE channel_user_binding SET channel_user_id='902276035' WHERE id=$1", binding)
	changedChat := activity("todo", "blocked", time.Now())
	tick()
	if len(sender.texts) != 2 || status(changedChat) != "pending" {
		t.Fatal("chat replacement redirected alert")
	}
	f.Exec(t, "UPDATE channel_user_binding SET channel_user_id='902276034' WHERE id=$1", binding)

	sender.err = &telegram.IssueAlertError{Kind: "rate-limited", RetryAfter: time.Second}
	rateLimited := activity("todo", "blocked", time.Now())
	tick()
	if status(rateLimited) != "pending" {
		t.Fatal("429 was not queued for retry")
	}
	f.Exec(t, "UPDATE zbs_telegram_issue_alert_delivery SET next_attempt_at=now() WHERE rule_id=$1 AND activity_key=$2", rule, rateLimited)
	sender.err = &telegram.IssueAlertError{Kind: "delivery-unconfirmed", Unknown: true}
	tick()
	if status(rateLimited) != "unknown" {
		t.Fatal("ambiguous outcome was not made visible")
	}
	calls := len(sender.texts)
	tick()
	if len(sender.texts) != calls {
		t.Fatal("automatically resent ambiguous delivery")
	}

	sender.err = nil
	f.Exec(t, "UPDATE zbs_telegram_issue_alert_rule SET test_requested=true WHERE id=$1", rule)
	tick()
	tick()
	if len(sender.texts) != calls+1 || !strings.HasPrefix(sender.texts[calls], "TEST:") {
		t.Fatal("test message was missing, unlabelled, or duplicated")
	}
	otherAgent := f.Agent(t, "Unrelated agent", "")
	f.Exec(t, "UPDATE issue SET assignee_id=$2 WHERE id=$1", issue, otherAgent)
	activity("todo", "blocked", time.Now())
	tick()
	if len(sender.texts) != calls+1 {
		t.Fatal("unrelated agent generated an alert")
	}
}
