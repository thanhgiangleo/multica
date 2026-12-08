package zbs

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
)

// GetGatewayDailyRule returns owner-only routing metadata without bot credentials
// or report figures. Target verification always checks the current bindings.
func (h *Handler) GetGatewayDailyRule(w http.ResponseWriter, r *http.Request) {
	if chi.URLParam(r, "id") != dailyWorkspace || r.Header.Get("X-User-ID") != dailyOwner ||
		r.Header.Get("X-Actor-Source") == "task_token" || r.Header.Get("X-Agent-ID") != "" {
		dailyError(w, http.StatusForbidden)
		return
	}
	if h.DB == nil || h.TelegramDailySender == nil {
		dailyError(w, http.StatusServiceUnavailable)
		return
	}
	var rule dailyRule
	err := h.DB.QueryRow(r.Context(), `SELECT installation_id::text,telegram_bot_id,telegram_chat_id,enabled
		FROM zbs_gateway_daily_telegram_rule WHERE workspace_id=$1::uuid AND owner_user_id=$2::uuid AND agent_id=$3::uuid`,
		dailyWorkspace, dailyOwner, dailyLeader).Scan(&rule.InstallationID, &rule.BotID, &rule.ChatID, &rule.Enabled)
	if errors.Is(err, pgx.ErrNoRows) {
		dailyJSON(w, http.StatusOK, map[string]any{"enabled": false, "target_verified": false, "scope": "providers-only"})
		return
	}
	if err != nil {
		dailyError(w, http.StatusServiceUnavailable)
		return
	}
	var config json.RawMessage
	var chat string
	err = h.DB.QueryRow(r.Context(), dailyTargetSQL, dailyWorkspace, dailyLeader, dailyOwner).Scan(&config, &chat)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		dailyError(w, http.StatusServiceUnavailable)
		return
	}
	verified := err == nil && chat == rule.ChatID
	dailyJSON(w, http.StatusOK, map[string]any{"enabled": rule.Enabled, "target_verified": verified,
		"scope": "providers-only", "installation_id": rule.InstallationID, "bot_id": rule.BotID, "chat_id": rule.ChatID})
}
