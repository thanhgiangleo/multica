package zbs

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func TestVPNMonitorScope(t *testing.T) {
	s := vpnMonitorScope{workspace: uuid.New(), project: uuid.New(), owner: uuid.New()}
	ws, proj, owner := s.workspace.String(), s.project.String(), s.owner.String()
	if !s.permits(ws, proj, owner) || s.permits(ws, proj, "") || s.permits(ws, proj, uuid.NewString()) ||
		s.permits(ws, uuid.NewString(), owner) || s.permits(uuid.NewString(), proj, owner) {
		t.Fatal("unexpected scope decision")
	}
	off := vpnMonitorScope{}
	if off.permits(uuid.Nil.String(), uuid.Nil.String(), uuid.Nil.String()) {
		t.Fatal("unconfigured scope must deny")
	}
}

func TestVPNMonitorAccess(t *testing.T) {
	if testZBSHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	project := dbfx.Project(t, "Private VPN project", testutil.Cols{"visibility": "private", "lead_type": "member", "lead_id": testUserID})
	other := dbfx.User(t, "Other member", "vpn-other@example.invalid")
	dbfx.Member(t, testWorkspaceID, other, "admin")
	for _, user := range []string{testUserID, other} {
		dbfx.Exec(t, `INSERT INTO project_member (workspace_id, project_id, user_id, added_by) VALUES ($1, $2, $3, $4)`, testWorkspaceID, project, user, testUserID)
	}
	path := filepath.Join(t.TempDir(), "missing.json")
	t.Setenv("MULTICA_ZBS_VPN_MONITOR_SNAPSHOT", path)
	t.Setenv("MULTICA_ZBS_VPN_MONITOR_WORKSPACE", testWorkspaceID)
	t.Setenv("MULTICA_ZBS_VPN_MONITOR_PROJECT", project)
	t.Setenv("MULTICA_ZBS_VPN_MONITOR_OWNER", testUserID)
	router := chi.NewRouter()
	router.Route("/api/workspaces/{id}", func(r chi.Router) {
		Register(r, testZBSHandler, testHandler.Queries)
	})
	for _, tc := range []struct {
		name, user, project, source string
		status                      int
	}{
		{"owner", testUserID, project, "", http.StatusOK},
		{"other admin", other, project, "", http.StatusNotFound},
		{"wrong project", testUserID, uuid.NewString(), "", http.StatusNotFound},
		{"machine credential", testUserID, project, "task_token", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+testWorkspaceID+"/zbs/projects/"+tc.project+"/vpn-monitor", nil)
			req.Header.Set("X-User-ID", tc.user)
			req.Header.Set("X-Actor-Source", tc.source)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", rec.Code, tc.status, rec.Body.String())
			}
			if tc.status == http.StatusOK && (!strings.Contains(rec.Body.String(), `"snapshot":null`) || rec.Header().Get("Cache-Control") != "private, no-store") {
				t.Fatalf("expected uncached unavailable snapshot; got %s", rec.Body.String())
			}
		})
	}
}

func TestVPNMonitorSnapshot(t *testing.T) {
	p := filepath.Join(t.TempDir(), "latest.json")
	if readVPNMonitorSnapshot(p) != nil {
		t.Fatal("missing snapshot should be unavailable")
	}
	input := `{"vpn":{"generated_at":"2026-01-01T00:00:00Z","coverage_errors":{"node-b":"private detail"},"targets":[
		{"label":"a","platform":"lab","status":"ok","host":"example.invalid","sessions":[{"path":"private-session"}],"before":{"connected":1}},
		{"label":"b","platform":"lab","status":"ok","before":{"connected":0},"openvpn2_company":{"LoadState":"loaded","ActiveState":"active","tun_up":false}},
		{"label":"c","platform":"lab","status":"skipped","before":{"connected":1}},
		{"label":"d","platform":"lab","status":"ok","openvpn2_company":{"LoadState":"loaded","ActiveState":"active"}},
		{"label":"e","platform":"lab","status":"ok","before":{"connected":1},"after":{"connected":0},"openvpn2_company":{"LoadState":"not-found"}}
	]}}`
	if err := os.WriteFile(p, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	snap := readVPNMonitorSnapshot(p)
	if snap == nil || len(snap.Targets) != 5 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	for i, want := range []string{"connected", "disconnected", "unmeasured", "unmeasured", "disconnected"} {
		if got := snap.Targets[i].State; got != want {
			t.Errorf("target %d: got %s, want %s", i, got, want)
		}
	}
	if len(snap.Incomplete) != 1 || snap.Incomplete[0] != "node-b" || snap.AgeSeconds <= 0 {
		t.Fatalf("unexpected coverage or age: %+v", snap)
	}
	data, err := json.Marshal(snap)
	if err != nil || strings.Contains(string(data), "example.invalid") || strings.Contains(string(data), "private-session") || strings.Contains(string(data), "private detail") {
		t.Fatal("raw fleet data leaked or failed to marshal")
	}
}
