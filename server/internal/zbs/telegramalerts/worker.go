// Package telegramalerts delivers opt-in issue status alerts without changing
// the Telegram bot's conversation agent. Rules are administered server-side.
package telegramalerts

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/util"
)

const maxAttempts = 5

// Sender keeps the stored bot credential inside the Telegram integration.
type Sender interface {
	Send(context.Context, json.RawMessage, int64, string) (int64, error)
}

type Worker struct {
	pool   *pgxpool.Pool
	sender Sender
	appURL string
	logger *slog.Logger
	done   chan struct{}
	once   sync.Once
}

func New(pool *pgxpool.Pool, sender Sender, appURL string, logger *slog.Logger) (*Worker, error) {
	parsed, err := url.Parse(appURL)
	if pool == nil || sender == nil || err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("telegram issue alerts require pool, sender and HTTPS app URL")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{pool: pool, sender: sender, appURL: strings.TrimRight(appURL, "/"), logger: logger, done: make(chan struct{})}, nil
}

func (w *Worker) Start(ctx context.Context) {
	w.once.Do(func() {
		go func() {
			defer close(w.done)
			ticker := time.NewTicker(15 * time.Second)
			defer ticker.Stop()
			for {
				if err := w.tick(ctx); err != nil && ctx.Err() == nil {
					// Never log query arguments, config blobs, or provider errors.
					w.logger.Error("telegram issue alerts: database operation failed")
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	})
}

func (w *Worker) WaitWithTimeout(timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-w.done:
		return true
	case <-timer.C:
		return false
	}
}

// Activity rows are durable and uniquely identify each transition, including a
// second blocked transition after an unblock. Non-status edits create no alert.
const enqueueSQL = `INSERT INTO zbs_telegram_issue_alert_delivery
    (rule_id, activity_key, issue_id, occurred_at)
SELECT r.id, a.id::text, a.issue_id, a.created_at
FROM zbs_telegram_issue_alert_rule r
JOIN activity_log a ON a.workspace_id = r.workspace_id
JOIN issue i ON i.id = a.issue_id AND i.workspace_id = r.workspace_id
WHERE r.enabled AND a.created_at >= r.enabled_at
    AND a.action = 'status_changed' AND a.details->>'to' = 'blocked'
    AND a.details->>'from' IS NOT NULL AND a.details->>'from' <> 'blocked'
    AND i.assignee_type = 'agent' AND i.assignee_id = r.agent_id
    AND NOT EXISTS (SELECT 1 FROM zbs_telegram_issue_alert_delivery d
        WHERE d.rule_id = r.id AND d.activity_key = a.id::text)
ORDER BY a.created_at, a.id LIMIT 100
ON CONFLICT (rule_id, activity_key) DO NOTHING`

const enqueueTestSQL = `INSERT INTO zbs_telegram_issue_alert_delivery
    (rule_id, activity_key, occurred_at)
SELECT r.id, 'test', now() FROM zbs_telegram_issue_alert_rule r
WHERE r.enabled AND r.test_requested
ON CONFLICT (rule_id, activity_key) DO NOTHING`

const claimSQL = `UPDATE zbs_telegram_issue_alert_delivery d
SET status = 'sending', attempts = d.attempts + 1, updated_at = now()
FROM (SELECT q.rule_id, q.activity_key FROM zbs_telegram_issue_alert_delivery q
    JOIN zbs_telegram_issue_alert_rule r ON r.id = q.rule_id AND r.enabled
    WHERE q.status = 'pending' AND q.next_attempt_at <= now()
    ORDER BY q.next_attempt_at, q.activity_key
    FOR UPDATE OF q SKIP LOCKED LIMIT 1) candidate
WHERE d.rule_id = candidate.rule_id AND d.activity_key = candidate.activity_key
RETURNING d.rule_id, d.activity_key, d.issue_id, d.occurred_at, d.attempts`

// Resolve all authority at send time, not from an event's untrusted body. Pin
// both the approved bot ID and private chat; replacing a bot cannot redirect an
// existing rule. An issue reassigned outside the rule fails closed.
const targetSQL = `SELECT ci.config, b.channel_user_id, ws.slug, ws.issue_prefix,
    COALESCE(i.number, 0)
FROM zbs_telegram_issue_alert_rule r
JOIN workspace ws ON ws.id = r.workspace_id
JOIN agent src ON src.id = r.agent_id AND src.workspace_id = r.workspace_id
    AND src.owner_id = r.recipient_user_id AND src.visibility = 'private'
    AND src.archived_at IS NULL
JOIN channel_installation ci ON ci.id = r.installation_id
    AND ci.workspace_id = r.workspace_id AND ci.channel_type = 'telegram'
    AND ci.status = 'active' AND ci.config->>'app_id' = r.telegram_bot_id
JOIN agent bot ON bot.id = ci.agent_id AND bot.workspace_id = r.workspace_id
    AND bot.owner_id = r.recipient_user_id AND bot.archived_at IS NULL
JOIN member m ON m.workspace_id = r.workspace_id AND m.user_id = r.recipient_user_id
JOIN channel_user_binding b ON b.installation_id = ci.id
    AND b.workspace_id = r.workspace_id AND b.multica_user_id = r.recipient_user_id
    AND b.channel_type = 'telegram' AND b.channel_user_id = r.telegram_chat_id
LEFT JOIN issue i ON i.id = $2::uuid AND i.workspace_id = r.workspace_id
    AND i.assignee_type = 'agent' AND i.assignee_id = r.agent_id
WHERE r.id = $1 AND r.enabled
    AND ($2::uuid IS NULL OR i.id IS NOT NULL)
    AND EXISTS (SELECT 1 FROM channel_chat_session_binding cb
        WHERE cb.installation_id = ci.id AND cb.channel_type = 'telegram'
        AND cb.channel_chat_id = b.channel_user_id AND cb.chat_type = 'p2p'
        AND cb.retired_at IS NULL)`

type delivery struct {
	ruleID   pgtype.UUID
	key      string
	issueID  pgtype.UUID
	occurred time.Time
	attempts int
}

func (w *Worker) tick(ctx context.Context) error {
	// A crashed worker may have sent before losing its ACK. Do not blindly
	// resend such records; operators must reconcile the visible unknown state.
	if _, err := w.pool.Exec(ctx, `UPDATE zbs_telegram_issue_alert_delivery
        SET status = 'unknown', error_kind = 'delivery-interrupted', updated_at = now()
        WHERE status = 'sending' AND updated_at < now() - interval '2 minutes'`); err != nil {
		return err
	}
	if _, err := w.pool.Exec(ctx, enqueueSQL); err != nil {
		return err
	}
	if _, err := w.pool.Exec(ctx, enqueueTestSQL); err != nil {
		return err
	}
	for n := 0; n < 20; n++ {
		var d delivery
		err := w.pool.QueryRow(ctx, claimSQL).Scan(&d.ruleID, &d.key, &d.issueID, &d.occurred, &d.attempts)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := w.deliver(ctx, d); err != nil {
			return err
		}
	}
	return nil
}

var issueKey = regexp.MustCompile(`^[A-Za-z0-9]{1,20}-[0-9]+$`)

func (w *Worker) deliver(ctx context.Context, d delivery) error {
	status, kind, wait := "failed", "target-unavailable", time.Duration(0)
	var config json.RawMessage
	var chat, slug, prefix string
	var number int32
	var messageID int64
	err := w.pool.QueryRow(ctx, targetSQL, d.ruleID, d.issueID).Scan(&config, &chat, &slug, &prefix, &number)
	if err != nil {
		if d.attempts < maxAttempts {
			status, wait = "pending", time.Duration(d.attempts)*time.Minute
		}
	} else if chatID, valid := telegram.ParseIssueAlertChatID(chat); valid {
		text := "TEST: GitHub Release Watch đã bật đường cảnh báo issue chuyển blocked. Đây là tin kiểm tra, không phải sự cố mới."
		if d.issueID.Valid {
			identifier := fmt.Sprintf("%s-%d", prefix, number)
			if !issueKey.MatchString(identifier) {
				identifier = util.UUIDToString(d.issueID)
			}
			link := w.appURL + "/" + url.PathEscape(slug) + "/issues/" + url.PathEscape(util.UUIDToString(d.issueID))
			text = fmt.Sprintf("GitHub Release Watch: %s đã chuyển blocked.\nThời điểm: %s.\n%s", identifier,
				d.occurred.In(time.FixedZone("ICT", 7*60*60)).Format("02/01/2006 15:04:05 -07:00"), link)
		}
		sendCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		messageID, err = w.sender.Send(sendCtx, config, chatID, text)
		cancel()
		if err == nil && messageID > 0 {
			status, kind = "sent", ""
		} else {
			var sendErr *telegram.IssueAlertError
			status, kind = "unknown", "delivery-unconfirmed"
			if errors.As(err, &sendErr) {
				kind = sendErr.Kind
				if !sendErr.Unknown {
					status = "failed"
					if sendErr.RetryAfter > 0 && d.attempts < maxAttempts {
						status, wait = "pending", sendErr.RetryAfter
					}
				}
			}
		}
	}
	_, err = w.pool.Exec(ctx, `UPDATE zbs_telegram_issue_alert_delivery
        SET status = $3, message_id = NULLIF($4::bigint, 0), error_kind = $5,
            next_attempt_at = now() + make_interval(secs => $6::double precision), updated_at = now()
        WHERE rule_id = $1 AND activity_key = $2 AND status = 'sending'`,
		d.ruleID, d.key, status, messageID, kind, wait.Seconds())
	if err == nil {
		w.logger.Info("telegram issue alert delivery", "rule_id", util.UUIDToString(d.ruleID),
			"activity_key", d.key, "status", status, "error_kind", kind)
	}
	return err
}
