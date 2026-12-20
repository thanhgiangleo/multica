package handler

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	obsmetrics "github.com/multica-ai/multica/server/internal/metrics"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

type agentConnectionRequest struct {
	protocol.ConnectionCommand
	protocol.ConnectionResult
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (h *Handler) connectionAgent(w http.ResponseWriter, r *http.Request) (db.Agent, db.AgentRuntime, bool) {
	a, ok := h.loadAgentForUser(w, r, chi.URLParam(r, "id"))
	if !ok {
		return a, db.AgentRuntime{}, false
	}
	if isMachineCredentialActor(r) || !h.canManageAgent(w, r, a) {
		if isMachineCredentialActor(r) {
			writeError(w, http.StatusForbidden, "only people can manage connections")
		}
		return a, db.AgentRuntime{}, false
	}
	if a.ArchivedAt.Valid || !a.RuntimeID.Valid {
		writeError(w, http.StatusConflict, "agent has no active runtime")
		return a, db.AgentRuntime{}, false
	}
	rt, err := h.getAgentRuntime(r.Context(), obsmetrics.RuntimeLookupSourceRuntimeAPI, a.RuntimeID)
	if err != nil || rt.WorkspaceID != a.WorkspaceID {
		writeError(w, http.StatusNotFound, "runtime not found")
		return a, rt, false
	}
	// Managing an agent is not authority to operate someone else's private host.
	member, ok := h.workspaceMember(w, r, uuidToString(a.WorkspaceID))
	if !ok {
		return a, rt, false
	}
	if !h.canEditRuntime(r, member, rt) {
		writeError(w, http.StatusForbidden, "only runtime managers can operate this connection")
		return a, rt, false
	}
	if !protocol.SupportsConnectionCheck(rt.Provider) || rt.ProfileID.Valid || rt.RuntimeMode != "local" {
		writeError(w, http.StatusBadRequest, "connection checks support built-in Hermes, Claude and Codex only")
		return a, rt, false
	}
	return a, rt, true
}

func (h *Handler) RequestAgentConnection(w http.ResponseWriter, r *http.Request) {
	a, rt, ok := h.connectionAgent(w, r)
	if !ok {
		return
	}
	var input struct {
		Action string `json:"action"`
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&input) != nil || (input.Action != "check" && input.Action != "recover") {
		writeError(w, 400, "action must be check or recover")
		return
	}
	if input.Action == "recover" && !protocol.CanRecoverConnection(rt.Provider, rt.Status) {
		writeError(w, 409, "recovery is available only while offline or in error")
		return
	}
	tx, err := h.TxStarter.Begin(r.Context())
	if err != nil {
		writeError(w, 500, "failed to create connection request")
		return
	}
	defer tx.Rollback(r.Context())
	// A transaction-scoped lock serializes enqueue across API nodes without adding a blocking index.
	_, err = tx.Exec(r.Context(), `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, uuidToString(rt.ID))
	if err != nil {
		writeError(w, 500, "failed to lock connection request")
		return
	}
	var busy bool
	err = tx.QueryRow(r.Context(), `SELECT EXISTS(SELECT 1 FROM zbs_agent_connection_request WHERE runtime_id=$1 AND status IN ('pending','running') AND expires_at>now())`, rt.ID).Scan(&busy)
	if err != nil {
		writeError(w, 500, "failed to inspect connection requests")
		return
	}
	if busy {
		writeError(w, 409, "a connection request is already in progress")
		return
	}
	id := uuid.NewString()
	_, err = tx.Exec(r.Context(), `INSERT INTO zbs_agent_connection_request(id,agent_id,runtime_id,workspace_id,initiator_id,action) VALUES($1,$2,$3,$4,$5,$6)`, id, a.ID, rt.ID, a.WorkspaceID, requestUserID(r), input.Action)
	if err != nil {
		writeError(w, 500, "failed to queue connection request")
		return
	}
	if tx.Commit(r.Context()) != nil {
		writeError(w, 500, "failed to commit connection request")
		return
	}
	h.GetAgentConnection(w, r)
}

func (h *Handler) GetAgentConnection(w http.ResponseWriter, r *http.Request) {
	a, rt, ok := h.connectionAgent(w, r)
	if !ok {
		return
	}
	// Expiry makes a lost daemon/report visible rather than leaving an endless spinner.
	_, err := h.DB.Exec(r.Context(), `UPDATE zbs_agent_connection_request SET status='failed',code='daemon_unreachable',updated_at=now() WHERE agent_id=$1 AND status IN ('pending','running') AND expires_at<=now()`, a.ID)
	if err != nil {
		writeError(w, 500, "failed to inspect connection request")
		return
	}
	out := agentConnectionRequest{}
	var steps []byte
	err = h.DB.QueryRow(r.Context(), `SELECT id::text,action,status,steps,code,created_at,updated_at,expires_at FROM zbs_agent_connection_request WHERE agent_id=$1 ORDER BY created_at DESC LIMIT 1`, a.ID).Scan(&out.ID, &out.Action, &out.Status, &steps, &out.Code, &out.CreatedAt, &out.UpdatedAt, &out.ExpiresAt)
	if isNotFound(err) {
		writeJSON(w, 200, nil)
		return
	}
	if err != nil {
		writeError(w, 500, "failed to read connection request")
		return
	}
	_ = json.Unmarshal(steps, &out.Steps)
	if out.Steps == nil {
		out.Steps = []protocol.ConnectionStep{}
	}
	out.AgentID = uuidToString(a.ID)
	out.RuntimeID = uuidToString(rt.ID)
	out.Provider = rt.Provider
	// Registration alone is not proof of recovery: require a heartbeat after this request.
	if out.Status == "verifying" {
		if rt.Status == "online" && rt.LastSeenAt.Valid && rt.LastSeenAt.Time.After(out.UpdatedAt) {
			out.Status = "completed"
			out.Code = ""
		} else if time.Now().After(out.ExpiresAt) {
			out.Status = "failed"
			out.Code = "heartbeat_missing"
		}
		if out.Status != "verifying" {
			if _, err = h.DB.Exec(r.Context(), `UPDATE zbs_agent_connection_request SET status=$2,code=$3 WHERE id=$1 AND status='verifying'`, out.ID, out.Status, out.Code); err != nil {
				writeError(w, 500, "failed to verify connection")
				return
			}
		}
	}
	writeJSON(w, 200, out)
}

func (h *Handler) ClaimAgentConnection(w http.ResponseWriter, r *http.Request) {
	rt, ok := h.requireDaemonRuntimeAccess(w, r, chi.URLParam(r, "runtimeId"))
	if !ok {
		return
	}
	rows, err := h.DB.Query(r.Context(), `WITH next AS (SELECT id FROM zbs_agent_connection_request WHERE runtime_id=$1 AND status='pending' AND expires_at>now() ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED) UPDATE zbs_agent_connection_request q SET status='running',updated_at=now() FROM next WHERE q.id=next.id RETURNING q.id::text,q.agent_id::text,q.action,q.workspace_id::text`, rt.ID)
	if err != nil {
		writeError(w, 500, "failed to claim connection request")
		return
	}
	defer rows.Close()
	commands := []protocol.ConnectionCommand{}
	for rows.Next() {
		var c protocol.ConnectionCommand
		if rows.Scan(&c.ID, &c.AgentID, &c.Action, &c.WorkspaceID) != nil {
			writeError(w, 500, "invalid connection request")
			return
		}
		c.RuntimeID = uuidToString(rt.ID)
		c.Provider = rt.Provider
		// State may have changed since the person clicked Recover.
		if c.Action == "recover" && !protocol.CanRecoverConnection(rt.Provider, rt.Status) {
			c.Action = "check"
		}
		commands = append(commands, c)
	}
	if rows.Err() != nil {
		writeError(w, 500, "failed to claim connection request")
		return
	}
	writeJSON(w, 200, commands)
}

func (h *Handler) ReportAgentConnection(w http.ResponseWriter, r *http.Request) {
	rt, ok := h.requireDaemonRuntimeAccess(w, r, chi.URLParam(r, "runtimeId"))
	if !ok {
		return
	}
	id, ok := parseUUIDOrBadRequest(w, chi.URLParam(r, "requestId"), "request_id")
	if !ok {
		return
	}
	var result protocol.ConnectionResult
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&result) != nil || len(result.Steps) > 10 || (result.Status != "completed" && result.Status != "failed" && result.Status != "verifying") {
		writeError(w, 400, "invalid connection report")
		return
	}
	// Only stable machine codes cross the boundary; no subprocess output, credentials or URLs.
	valid := map[string]bool{"": true, "dns_failed": true, "connect_failed": true, "tls_failed": true, "auth_failed": true, "server_failed": true, "cli_unavailable": true, "runtime_busy": true, "reconnect_failed": true, "heartbeat_missing": true, "runtime_changed": true}
	if !valid[result.Code] {
		writeError(w, 400, "invalid diagnostic code")
		return
	}
	for _, s := range result.Steps {
		if (s.Name != "dns" && s.Name != "multica" && s.Name != "cli" && s.Name != "reconnect") || (s.Status != "passed" && s.Status != "failed" && s.Status != "skipped") || !valid[s.Code] {
			writeError(w, 400, "invalid diagnostic step")
			return
		}
	}
	steps, _ := json.Marshal(result.Steps)
	tag, err := h.DB.Exec(r.Context(), `UPDATE zbs_agent_connection_request SET status=$3,steps=$4,code=$5,updated_at=now() WHERE id=$1 AND runtime_id=$2 AND status='running' AND expires_at>now()`, id, rt.ID, result.Status, steps, result.Code)
	if err != nil {
		writeError(w, 500, "failed to store connection report")
		return
	}
	if tag.RowsAffected() != 1 {
		writeError(w, 409, "connection request expired or already settled")
		return
	}
	writeJSON(w, 200, map[string]string{"status": "ok"})
}
