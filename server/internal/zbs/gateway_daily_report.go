package zbs

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"regexp"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/util"
)

const dailyWorkspace = "e1db11a9-5cde-4e2d-91ab-5220c9b94740"
const dailyOwner = "dab7ff15-0909-407f-9b0d-d92076dfb1e9"
const dailyLeader = "0e258ae4-dc6d-4c42-a7b2-868307f7f3d5"
const dailyCollector = "a3b64806-1822-41ae-ae41-3d5a3d5c5aa1"
const dailyPilot = "db618b82-cc3b-48df-98e8-c5a39c5a3149"

type dailyReport struct {
	Version    int                          `json:"version"`
	RequestID  string                       `json:"request_id"`
	Cutoff     string                       `json:"cutoff"`
	Scope      string                       `json:"scope"`
	Timezone   string                       `json:"timezone"`
	Status     string                       `json:"status"`
	SnapshotAt string                       `json:"snapshot_at,omitempty"`
	Blocker    string                       `json:"blocker,omitempty"`
	Providers  map[string]map[string]string `json:"providers,omitempty"`
}

type dailyRule struct {
	InstallationID string `json:"installation_id"`
	BotID          string `json:"bot_id"`
	ChatID         string `json:"chat_id"`
	Enabled        bool   `json:"enabled"`
}

type dailyDelivery struct {
	RequestID string `json:"request_id"`
	Cutoff    string `json:"cutoff"`
	Delivery  string `json:"report_delivery"`
	MessageID int64  `json:"message_id,omitempty"`
	Blocker   string `json:"blocker,omitempty"`
}

var dailyInteger = regexp.MustCompile(`^(0|[1-9][0-9]{0,23})$`)
var dailyDecimal = regexp.MustCompile(`^(0|[1-9][0-9]{0,17})(\.[0-9]{1,18})?$`)
var dailyBlockers = map[string]bool{
	"BLOCKED_LITELLM_SOURCE": true, "BLOCKED_COVERAGE": true, "BLOCKED_CREDENTIALS": true,
	"BLOCKED_ROUTING": true, "BLOCKED_BUSY": true, "BLOCKED_CONFLICT": true, "BLOCKED_JOB": true,
}
var dailyAnthropicTokens = []string{"usage_input_tokens_no_cache", "usage_input_tokens_cache_write_5m",
	"usage_input_tokens_cache_write_1h", "usage_input_tokens_cache_read", "usage_output_tokens"}

func dailyRequestID(cutoff string) string {
	ns, _ := util.ParseUUID(dailyPilot)
	sum := sha1.New()
	sum.Write(ns.Bytes[:])
	sum.Write([]byte("providers-only:" + cutoff))
	id := sum.Sum(nil)[:16]
	id[6] = (id[6] & 0x0f) | 0x50
	id[8] = (id[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

func decodeDaily(data []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return errors.New("invalid daily report")
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return errors.New("invalid daily report")
	}
	return nil
}

func validateDailyReport(p dailyReport, now time.Time) error {
	invalid := errors.New("invalid daily report")
	cutoff, err := time.Parse("2006-01-02", p.Cutoff)
	if err != nil || cutoff.Format("2006-01-02") != p.Cutoff || !cutoff.Before(now.UTC().Truncate(24*time.Hour)) ||
		p.Version != 1 || p.RequestID != dailyRequestID(p.Cutoff) || p.Scope != "providers-only" || p.Timezone != "UTC" {
		return invalid
	}
	if p.Status == "BLOCKED" {
		if !dailyBlockers[p.Blocker] || p.SnapshotAt != "" || p.Providers != nil {
			return invalid
		}
		return nil
	}
	collected, err := time.Parse(time.RFC3339Nano, p.SnapshotAt)
	if p.Status != "COMPLETED" || p.Blocker != "" || err != nil || collected.After(now) || collected.Before(cutoff.Add(24*time.Hour)) || len(p.Providers) != 2 {
		return invalid
	}
	router, ok := p.Providers["OpenRouter"]
	if !ok || len(router) != 2 || !dailyInteger.MatchString(router["tokens_total"]) || !dailyDecimal.MatchString(router["usage_usd_credits"]) {
		return invalid
	}
	anthropic, ok := p.Providers["Anthropic"]
	if !ok || len(anthropic) != len(dailyAnthropicTokens)+3 || !dailyDecimal.MatchString(anthropic["cost_usd"]) ||
		!dailyInteger.MatchString(anthropic["tokens_total"]) || !dailyInteger.MatchString(anthropic["web_search_count"]) {
		return invalid
	}
	total := new(big.Int)
	for _, key := range dailyAnthropicTokens {
		if !dailyInteger.MatchString(anthropic[key]) {
			return invalid
		}
		value, _ := new(big.Int).SetString(anthropic[key], 10)
		total.Add(total, value)
	}
	if total.String() != anthropic["tokens_total"] {
		return invalid
	}
	return nil
}

// formatDailyReport is canonical content for delivery digests; preserve its bytes.
// Human-facing number, time, and heading formatting belongs in displayDailyReport.
func formatDailyReport(p dailyReport) string {
	if p.Status == "BLOCKED" {
		return fmt.Sprintf("ULTRON — báo cáo OpenRouter + Anthropic\nNgày dữ liệu: %s UTC\nThu thập BLOCKED: %s. Chưa có số liệu đủ hai nguồn.\nReceipt: %s", p.Cutoff, p.Blocker, p.RequestID)
	}
	router, anthropic := p.Providers["OpenRouter"], p.Providers["Anthropic"]
	return fmt.Sprintf("ULTRON — báo cáo OpenRouter + Anthropic\nNgày dữ liệu: %s UTC (một ngày đã đóng)\n\nOpenRouter\n• Token: %s\n• Usage: %s USD credits (không gồm BYOK riêng)\n\nAnthropic\n• Token: %s\n• Input không cache: %s\n• Cache write 5m / 1h: %s / %s\n• Cache read: %s\n• Output: %s\n• Chi phí: %s USD\n• Web searches: %s (không tính vào token)\n\nPhạm vi: chỉ hai provider; chưa gồm LiteLLM. Không phải live balance.\nThu lúc: %s\nReceipt: %s",
		p.Cutoff, router["tokens_total"], router["usage_usd_credits"], anthropic["tokens_total"],
		anthropic["usage_input_tokens_no_cache"], anthropic["usage_input_tokens_cache_write_5m"],
		anthropic["usage_input_tokens_cache_write_1h"], anthropic["usage_input_tokens_cache_read"],
		anthropic["usage_output_tokens"], anthropic["cost_usd"], anthropic["web_search_count"], p.SnapshotAt, p.RequestID)
}

func dailyReportDigest(p dailyReport) string {
	digest := sha256.Sum256([]byte(formatDailyReport(p)))
	return hex.EncodeToString(digest[:])
}

func dailyJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func dailyError(w http.ResponseWriter, status int) {
	dailyJSON(w, status, map[string]string{"error": "daily report unavailable"})
}

func dailyRead(w http.ResponseWriter, r *http.Request, out any) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16384))
	if err != nil || decodeDaily(body, out) != nil {
		dailyError(w, http.StatusBadRequest)
		return false
	}
	return true
}

// The bot stays on its original agent. All routing authority is resolved from
// installed-bot and owner-private bindings immediately before sending.
const dailyTargetSQL = `SELECT ci.config, b.channel_user_id
FROM zbs_gateway_daily_telegram_rule r
JOIN agent src ON src.id=r.agent_id AND src.workspace_id=r.workspace_id
    AND src.owner_id=r.owner_user_id AND src.visibility='private' AND src.archived_at IS NULL
JOIN channel_installation ci ON ci.id=r.installation_id AND ci.workspace_id=r.workspace_id
    AND ci.channel_type='telegram' AND ci.status='active' AND ci.config->>'app_id'=r.telegram_bot_id
JOIN agent bot ON bot.id=ci.agent_id AND bot.workspace_id=r.workspace_id
    AND bot.owner_id=r.owner_user_id AND bot.archived_at IS NULL
JOIN member m ON m.workspace_id=r.workspace_id AND m.user_id=r.owner_user_id
JOIN channel_user_binding b ON b.installation_id=ci.id AND b.workspace_id=r.workspace_id
    AND b.multica_user_id=r.owner_user_id AND b.channel_type='telegram' AND b.channel_user_id=r.telegram_chat_id
WHERE r.workspace_id=$1::uuid AND r.agent_id=$2::uuid AND r.owner_user_id=$3::uuid AND r.enabled
AND EXISTS(SELECT 1 FROM channel_chat_session_binding cb WHERE cb.installation_id=ci.id
    AND cb.channel_type='telegram' AND cb.channel_chat_id=b.channel_user_id AND cb.chat_type='p2p' AND cb.retired_at IS NULL)`

// DeliverGatewayDailyReport accepts only a server-authenticated FRIDAY issue
// task, never a human credential or a caller-selected destination.
func (h *Handler) DeliverGatewayDailyReport(w http.ResponseWriter, r *http.Request) {
	if chi.URLParam(r, "id") != dailyWorkspace || r.Header.Get("X-Actor-Source") != "task_token" ||
		r.Header.Get("X-Workspace-ID") != dailyWorkspace || r.Header.Get("X-Agent-ID") != dailyLeader || r.Header.Get("X-User-ID") != dailyOwner {
		dailyError(w, http.StatusForbidden)
		return
	}
	taskID, err := util.ParseUUID(r.Header.Get("X-Task-ID"))
	if err != nil {
		dailyError(w, http.StatusForbidden)
		return
	}
	var p dailyReport
	if !dailyRead(w, r, &p) {
		return
	}
	if validateDailyReport(p, time.Now()) != nil {
		dailyError(w, http.StatusBadRequest)
		return
	}
	response := dailyDelivery{RequestID: p.RequestID, Cutoff: p.Cutoff, Delivery: "blocked", Blocker: "BLOCKED_DELIVERY"}
	if h.DB == nil || h.TelegramDailySender == nil {
		dailyJSON(w, http.StatusOK, response)
		return
	}
	var issueID string
	var description string
	err = h.DB.QueryRow(r.Context(), `SELECT i.id::text, COALESCE(i.description,'') FROM agent_task_queue t
        JOIN issue i ON i.id=t.issue_id AND i.workspace_id=$2::uuid
        WHERE t.id=$1 AND t.agent_id=$3::uuid AND t.status='running'
        AND i.assignee_type='agent' AND i.assignee_id=t.agent_id AND i.parent_issue_id IS NULL
        AND i.creator_type='agent' AND i.creator_id=$4::uuid`, taskID, dailyWorkspace, dailyLeader, dailyCollector).Scan(&issueID, &description)
	if err != nil || !dailyNotificationMatches(description, p) {
		dailyError(w, http.StatusForbidden)
		return
	}
	var config json.RawMessage
	var chat string
	err = h.DB.QueryRow(r.Context(), dailyTargetSQL, dailyWorkspace, dailyLeader, dailyOwner).Scan(&config, &chat)
	chatID, valid := telegram.ParseIssueAlertChatID(chat)
	if err != nil || !valid {
		dailyJSON(w, http.StatusOK, response)
		return
	}
	text := displayDailyReport(p)
	hash := dailyReportDigest(p)
	var claimed string
	err = h.DB.QueryRow(r.Context(), `INSERT INTO zbs_gateway_daily_telegram_delivery
        (workspace_id,request_id,issue_id,cutoff,content_sha256,status) VALUES($1::uuid,$2::uuid,$3::uuid,$4::date,$5,'sending')
        ON CONFLICT(workspace_id,request_id) DO NOTHING RETURNING status`, dailyWorkspace, p.RequestID, issueID, p.Cutoff, hash).Scan(&claimed)
	if errors.Is(err, pgx.ErrNoRows) {
		var savedHash, status string
		var messageID int64
		err = h.DB.QueryRow(r.Context(), `SELECT content_sha256,status,COALESCE(message_id,0)
            FROM zbs_gateway_daily_telegram_delivery WHERE workspace_id=$1::uuid AND request_id=$2::uuid`, dailyWorkspace, p.RequestID).Scan(&savedHash, &status, &messageID)
		if err != nil || savedHash != hash {
			dailyError(w, http.StatusConflict)
			return
		}
		switch status {
		case "sent":
			if messageID <= 0 {
				dailyError(w, http.StatusConflict)
				return
			}
			response.Delivery, response.MessageID, response.Blocker = "sent", messageID, ""
		case "blocked":
			response.Delivery, response.Blocker = "blocked", "BLOCKED_DELIVERY"
		case "sending", "unknown":
			response.Delivery, response.Blocker = "unknown", "BLOCKED_DELIVERY_UNKNOWN"
		default:
			dailyError(w, http.StatusConflict)
			return
		}
		dailyJSON(w, http.StatusOK, response)
		return
	}
	if err != nil {
		dailyError(w, http.StatusServiceUnavailable)
		return
	}
	// No network retry. A crash or lost Telegram ACK leaves an unknown outcome,
	// never permission to send the same daily report twice.
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	messageID, sendErr := h.TelegramDailySender.Send(ctx, config, chatID, text)
	cancel()
	response.Delivery, response.Blocker = "unknown", "BLOCKED_DELIVERY_UNKNOWN"
	if sendErr == nil && messageID > 0 {
		response.Delivery, response.MessageID, response.Blocker = "sent", messageID, ""
	} else {
		var typed *telegram.IssueAlertError
		if errors.As(sendErr, &typed) && !typed.Unknown {
			response.Delivery, response.Blocker = "blocked", "BLOCKED_DELIVERY"
		}
	}
	persist, cancelPersist := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
	defer cancelPersist()
	tag, err := h.DB.Exec(persist, `UPDATE zbs_gateway_daily_telegram_delivery SET status=$3,message_id=NULLIF($4::bigint,0),updated_at=now()
        WHERE workspace_id=$1::uuid AND request_id=$2::uuid AND status='sending'`, dailyWorkspace, p.RequestID, response.Delivery, response.MessageID)
	if err != nil || tag.RowsAffected() != 1 {
		response.Delivery, response.Blocker = "unknown", "BLOCKED_DELIVERY_UNKNOWN"
		response.MessageID = 0
	}
	dailyJSON(w, http.StatusOK, response)
}

func dailyNotificationMatches(description string, p dailyReport) bool {
	var payload struct {
		Version   int    `json:"version"`
		RequestID string `json:"request_id"`
		Action    string `json:"action"`
		Cutoff    string `json:"cutoff"`
		Scope     string `json:"scope"`
	}
	return decodeDaily([]byte(description), &payload) == nil && payload.Version == 1 && payload.RequestID == p.RequestID &&
		payload.Action == "provider-status" && payload.Cutoff == p.Cutoff && payload.Scope == "providers-only"
}

// ConfigureGatewayDailyRule is human-only and pins an existing owner-bound bot;
// it never accepts, reveals, or changes a bot credential or conversation agent.
func (h *Handler) ConfigureGatewayDailyRule(w http.ResponseWriter, r *http.Request) {
	if chi.URLParam(r, "id") != dailyWorkspace || r.Header.Get("X-User-ID") != dailyOwner || r.Header.Get("X-Actor-Source") == "task_token" || r.Header.Get("X-Agent-ID") != "" {
		dailyError(w, http.StatusForbidden)
		return
	}
	var rule dailyRule
	if !dailyRead(w, r, &rule) {
		return
	}
	installation, err := util.ParseUUID(rule.InstallationID)
	_, chatValid := telegram.ParseIssueAlertChatID(rule.ChatID)
	if err != nil || !chatValid || !dailyInteger.MatchString(rule.BotID) {
		dailyError(w, http.StatusBadRequest)
		return
	}
	if h.DB == nil || h.TelegramDailySender == nil {
		dailyError(w, http.StatusServiceUnavailable)
		return
	}
	if !rule.Enabled {
		var disabled bool
		err = h.DB.QueryRow(r.Context(), `UPDATE zbs_gateway_daily_telegram_rule SET enabled=false,updated_at=now()
            WHERE workspace_id=$1::uuid AND owner_user_id=$2::uuid AND agent_id=$3::uuid
                AND installation_id=$4 AND telegram_bot_id=$5 AND telegram_chat_id=$6
            RETURNING enabled`, dailyWorkspace, dailyOwner, dailyLeader, installation, rule.BotID, rule.ChatID).Scan(&disabled)
		if err != nil {
			dailyError(w, http.StatusConflict)
			return
		}
		dailyJSON(w, http.StatusOK, map[string]any{"enabled": false, "scope": "providers-only"})
		return
	}
	var matches bool
	err = h.DB.QueryRow(r.Context(), `SELECT EXISTS(SELECT 1 FROM channel_installation ci
        JOIN agent bot ON bot.id=ci.agent_id AND bot.workspace_id=ci.workspace_id AND bot.owner_id=$2::uuid AND bot.archived_at IS NULL
        JOIN agent src ON src.id=$3::uuid AND src.workspace_id=ci.workspace_id AND src.owner_id=$2::uuid AND src.visibility='private' AND src.archived_at IS NULL
        JOIN member m ON m.workspace_id=ci.workspace_id AND m.user_id=$2::uuid
        JOIN channel_user_binding b ON b.installation_id=ci.id AND b.workspace_id=ci.workspace_id AND b.multica_user_id=$2::uuid
            AND b.channel_type='telegram' AND b.channel_user_id=$5
        WHERE ci.id=$1 AND ci.workspace_id=$4::uuid AND ci.channel_type='telegram' AND ci.status='active' AND ci.config->>'app_id'=$6
        AND EXISTS(SELECT 1 FROM channel_chat_session_binding cb WHERE cb.installation_id=ci.id AND cb.channel_type='telegram'
            AND cb.channel_chat_id=b.channel_user_id AND cb.chat_type='p2p' AND cb.retired_at IS NULL))`, installation, dailyOwner, dailyLeader, dailyWorkspace, rule.ChatID, rule.BotID).Scan(&matches)
	if err != nil || !matches {
		dailyError(w, http.StatusConflict)
		return
	}
	_, err = h.DB.Exec(r.Context(), `INSERT INTO zbs_gateway_daily_telegram_rule(workspace_id,owner_user_id,agent_id,installation_id,telegram_bot_id,telegram_chat_id,enabled)
        VALUES($1::uuid,$2::uuid,$3::uuid,$4,$5,$6,$7) ON CONFLICT(workspace_id) DO UPDATE SET
        owner_user_id=EXCLUDED.owner_user_id,agent_id=EXCLUDED.agent_id,installation_id=EXCLUDED.installation_id,
        telegram_bot_id=EXCLUDED.telegram_bot_id,telegram_chat_id=EXCLUDED.telegram_chat_id,enabled=EXCLUDED.enabled,updated_at=now()`, dailyWorkspace, dailyOwner, dailyLeader, installation, rule.BotID, rule.ChatID, rule.Enabled)
	if err != nil {
		dailyError(w, http.StatusServiceUnavailable)
		return
	}
	dailyJSON(w, http.StatusOK, map[string]any{"enabled": rule.Enabled, "scope": "providers-only"})
}
