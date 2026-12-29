package zbs

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/handler"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type vpnMonitorScope struct {
	workspace, project, owner uuid.UUID
}

func (s vpnMonitorScope) permits(workspace, user string) bool {
	return s.workspace != uuid.Nil && s.project != uuid.Nil && s.owner != uuid.Nil &&
		s.workspace.String() == workspace && s.owner.String() == user
}

type vpnMonitorTarget struct {
	Label  string `json:"label"`
	Group  string `json:"group"`
	Owner  string `json:"owner"`
	Engine string `json:"engine"`
	State  string `json:"state"`
	// Signal is empty for scanned machines, else "live" or "lost".
	Signal string `json:"signal,omitempty"`
}

type fleetVPNTarget struct {
	Owner    string `json:"owner"`
	Label    string `json:"label"`
	Platform string `json:"platform"`
	Status   string `json:"status"`
	Before   *struct {
		Connected *int `json:"connected"`
	} `json:"before"`
	After *struct {
		Connected *int `json:"connected"`
	} `json:"after"`
	OpenVPN2 struct {
		LoadState   string `json:"LoadState"`
		ActiveState string `json:"ActiveState"`
		TunnelUp    *bool  `json:"tun_up"`
	} `json:"openvpn2_company"`
}

func (t fleetVPNTarget) project() vpnMonitorTarget {
	row := vpnMonitorTarget{Label: t.Label, Group: t.Platform, Owner: t.Owner, Engine: "Unknown", State: "unmeasured"}
	if t.Status != "ok" {
		return row
	}
	sessions := t.Before
	if t.After != nil {
		sessions = t.After
	}
	if sessions != nil && sessions.Connected != nil && *sessions.Connected > 0 {
		row.Engine, row.State = "OpenVPN 3", "connected"
	} else if t.OpenVPN2.LoadState == "loaded" {
		row.Engine = "OpenVPN 2"
		switch {
		case t.OpenVPN2.TunnelUp != nil && *t.OpenVPN2.TunnelUp:
			row.State = "connected"
		case t.OpenVPN2.TunnelUp != nil, t.OpenVPN2.ActiveState == "inactive", t.OpenVPN2.ActiveState == "failed":
			row.State = "disconnected"
		}
	} else if t.OpenVPN2.LoadState == "not-found" && sessions != nil && sessions.Connected != nil && *sessions.Connected == 0 {
		row.Engine, row.State = "OpenVPN 3", "disconnected"
	}
	return row
}

type vpnMonitorSnapshot struct {
	MeasuredAt time.Time          `json:"measured_at"`
	Targets    []vpnMonitorTarget `json:"targets"`
	// Age is measured by the server, so a skewed viewer clock cannot make old data look current.
	AgeSeconds int64 `json:"age_seconds"`
	// Incomplete names the sources the scanner could not inventory; their targets are absent.
	Incomplete []string `json:"incomplete"`
}

func readVPNMonitorSnapshot(path string) *vpnMonitorSnapshot {
	const limit = 1 << 20
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(data) > limit {
		return nil
	}
	// Never forward raw fleet records: they contain host and session metadata.
	var report struct {
		VPN struct {
			MeasuredAt     time.Time                  `json:"generated_at"`
			CoverageErrors map[string]json.RawMessage `json:"coverage_errors"`
			Targets        []fleetVPNTarget           `json:"targets"`
		} `json:"vpn"`
	}
	if json.Unmarshal(data, &report) != nil || report.VPN.MeasuredAt.IsZero() || report.VPN.Targets == nil {
		return nil
	}
	snap := &vpnMonitorSnapshot{MeasuredAt: report.VPN.MeasuredAt, Targets: make([]vpnMonitorTarget, 0, len(report.VPN.Targets)),
		AgeSeconds: int64(time.Since(report.VPN.MeasuredAt).Seconds()), Incomplete: []string{}}
	for source := range report.VPN.CoverageErrors {
		snap.Incomplete = append(snap.Incomplete, source)
	}
	slices.Sort(snap.Incomplete)
	for _, target := range report.VPN.Targets {
		if target.Label != "" && target.Platform != "" {
			snap.Targets = append(snap.Targets, target.project())
		}
	}
	return snap
}

func (h *Handler) GetVPNMonitor(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	path := os.Getenv("MULTICA_ZBS_VPN_MONITOR_SNAPSHOT")
	workspace, _ := uuid.Parse(os.Getenv("MULTICA_ZBS_VPN_MONITOR_WORKSPACE"))
	project, _ := uuid.Parse(os.Getenv("MULTICA_ZBS_VPN_MONITOR_PROJECT"))
	owner, _ := uuid.Parse(os.Getenv("MULTICA_ZBS_VPN_MONITOR_OWNER"))
	scope := vpnMonitorScope{workspace: workspace, project: project, owner: owner}
	user, ok := handler.RequireUserID(w, r)
	if !ok {
		return
	}
	if !filepath.IsAbs(path) || !scope.permits(chi.URLParam(r, "id"), user) {
		handler.WriteError(w, http.StatusNotFound, "not found")
		return
	}
	projectID := pgtype.UUID{Bytes: project, Valid: true}
	row, err := h.Queries.GetProjectInWorkspace(r.Context(), db.GetProjectInWorkspaceParams{
		ID: projectID, WorkspaceID: pgtype.UUID{Bytes: workspace, Valid: true},
	})
	if err != nil || row.Visibility != "private" {
		handler.WriteError(w, http.StatusNotFound, "not found")
		return
	}
	if !h.RequireProjectVisible(w, r, workspace.String(), projectID) {
		return
	}
	snap := readVPNMonitorSnapshot(path)
	applyVPNHeartbeats(snap, vpnHeartbeatTokens(path))
	handler.WriteJSON(w, http.StatusOK, struct {
		Snapshot *vpnMonitorSnapshot `json:"snapshot"`
	}{snap})
}
