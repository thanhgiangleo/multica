package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/multica-ai/multica/server/internal/analytics"
	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/realtime"
	"github.com/multica-ai/multica/server/internal/testutil"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

// confinedStack is the production wiring end to end: real router and hub, and
// the bus listeners main.go registers, including project routing and the
// per-recipient inbox check.
type confinedStack struct {
	fx                  *testutil.Fixture
	server              *httptest.Server
	bus                 *events.Bus
	wsID                string
	userID              string
	token               string
	inProject, outProj  string
	inIssue, outIssue   string
	noProjectIssue      string
	adminToken          string
	wsURL               string
	outsideUserID       string
	outsideUserToken    string
	outsideUserIssue    string
	outsideUserComment  string
	outsideUserAttachID string
}

func newConfinedStack(t *testing.T) *confinedStack {
	t.Helper()
	base := workspaceFixture(t)
	s := &confinedStack{}
	s.wsID = base.Workspace(t, "Confined e2e", "confined-e2e-"+strings.ToLower(t.Name()[:min(len(t.Name()), 20)])+time1())
	fx := testutil.New(testPool, s.wsID, testUserID)
	s.fx = fx
	fx.Member(t, s.wsID, testUserID, "owner")
	s.userID = fx.User(t, "Confined", "confined-e2e-"+time1()+"@example.test")
	fx.Member(t, s.wsID, s.userID, "member", testutil.Cols{"access_scope": "project"})
	s.inProject = fx.Project(t, "In "+time1())
	s.outProj = fx.Project(t, "Out "+time1())
	fx.Exec(t, `INSERT INTO project_member (project_id, user_id, workspace_id) VALUES ($1,$2,$3)`, s.inProject, s.userID, s.wsID)
	t.Cleanup(func() {
		_, _ = testPool.Exec(context.Background(), `DELETE FROM project_member WHERE user_id = $1`, s.userID)
	})

	s.inIssue = fx.Issue(t, "in "+time1(), testutil.Cols{"workspace_id": s.wsID, "project_id": s.inProject})
	s.outIssue = fx.Issue(t, "out "+time1(), testutil.Cols{"workspace_id": s.wsID, "project_id": s.outProj})
	s.noProjectIssue = fx.Issue(t, "none "+time1(), testutil.Cols{"workspace_id": s.wsID})

	hub := realtime.NewHub()
	go hub.Run()
	s.bus = events.New()
	q := db.New(testPool)
	registerListeners(s.bus, hub,
		withIssueProjectResolver(newIssueProjectResolver(q)),
		withInboxVisibility(newInboxVisibility(q)))
	router, _ := NewRouterWithOptions(testPool, hub, s.bus, analytics.NoopClient{}, nil, RouterOptions{})
	s.server = httptest.NewServer(router)
	t.Cleanup(s.server.Close)

	var err error
	if s.token, err = generateTestJWT(s.userID, "confined@example.test", "Confined"); err != nil {
		t.Fatal(err)
	}
	if s.adminToken, err = generateTestJWT(testUserID, integrationTestEmail, integrationTestName); err != nil {
		t.Fatal(err)
	}
	s.wsURL = "ws" + strings.TrimPrefix(s.server.URL, "http") + "/ws?workspace_id=" + s.wsID
	return s
}

func time1() string { return strings.ReplaceAll(time.Now().Format("150405.000000"), ".", "") }

func (s *confinedStack) call(t *testing.T, token, method, path string, body any) (int, []byte) {
	t.Helper()
	var rdr *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	} else {
		rdr = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, s.server.URL+path, rdr)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Workspace-ID", s.wsID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return resp.StatusCode, buf.Bytes()
}

// feed is a socket plus a goroutine that records every frame. A gorilla
// connection cannot be read again after a read deadline fires, so tests never
// poll the connection directly.
type feed struct {
	conn   *websocket.Conn
	mu     sync.Mutex
	frames []string
	raw    []string
	closed chan struct{}
}

func (s *confinedStack) dial(t *testing.T, token string) *feed {
	t.Helper()
	conn, resp, err := websocket.DefaultDialer.Dial(s.wsURL, http.Header{"Cookie": []string{auth.AuthCookieName + "=" + token}})
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	f := &feed{conn: conn, closed: make(chan struct{})}
	t.Cleanup(func() { conn.Close() })
	go func() {
		defer close(f.closed)
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var fr struct{ Type string }
			if json.Unmarshal(raw, &fr) == nil {
				f.mu.Lock()
				f.frames = append(f.frames, fr.Type)
				f.raw = append(f.raw, string(raw))
				f.mu.Unlock()
			}
		}
	}()
	if err := conn.WriteJSON(map[string]string{"type": "ping"}); err != nil {
		t.Fatal(err)
	}
	f.wait(t, "pong", 3*time.Second)
	f.reset()
	return f
}

func (f *feed) reset() {
	f.mu.Lock()
	f.frames, f.raw = nil, nil
	f.mu.Unlock()
}

func (f *feed) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.frames...)
}

func (f *feed) wait(t *testing.T, typ string, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if sliceHas(f.snapshot(), typ) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no %q frame within %s, got %v", typ, within, f.snapshot())
}

// settle returns every frame type seen after waiting for in-flight deliveries.
func (f *feed) settle(wait time.Duration) []string {
	time.Sleep(wait)
	return f.snapshot()
}

func (f *feed) rawText() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.raw, "\n")
}

func (f *feed) isClosed(within time.Duration) bool {
	select {
	case <-f.closed:
		return true
	case <-time.After(within):
		return false
	}
}

func sliceHas(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// A confined member's socket receives events of their project and the shared
// catalog, and nothing from other projects or from issues with no project.
func TestConfinedMember_RealtimeReceivesOnlyGrantedProject(t *testing.T) {
	s := newConfinedStack(t)
	conn := s.dial(t, s.token)

	publish := func(typ, issueID, projectID string) {
		issue := map[string]any{"id": issueID, "project_id": nil}
		if projectID != "" {
			issue["project_id"] = projectID
		}
		s.bus.Publish(events.Event{Type: typ, WorkspaceID: s.wsID, ActorType: "member", ActorID: testUserID, Payload: map[string]any{"issue": issue}})
	}
	publish(protocol.EventIssueCreated, s.outIssue, s.outProj)
	publish(protocol.EventIssueCreated, s.noProjectIssue, "")
	s.bus.Publish(events.Event{Type: protocol.EventCommentCreated, WorkspaceID: s.wsID, Payload: map[string]any{"comment": map[string]any{"id": "c", "issue_id": s.outIssue}}})
	got := conn.settle(400 * time.Millisecond)
	if sliceHas(got, protocol.EventIssueCreated) || sliceHas(got, protocol.EventCommentCreated) {
		t.Fatalf("confined member received out-of-scope content: %v", got)
	}

	publish(protocol.EventIssueCreated, s.inIssue, s.inProject)
	s.bus.Publish(events.Event{Type: protocol.EventCommentCreated, WorkspaceID: s.wsID, Payload: map[string]any{"comment": map[string]any{"id": "c2", "issue_id": s.inIssue}}})
	s.bus.Publish(events.Event{Type: protocol.EventLabelCreated, WorkspaceID: s.wsID, Payload: map[string]any{"label": map[string]any{"id": "l"}}})
	got = conn.settle(600 * time.Millisecond)
	for _, want := range []string{protocol.EventIssueCreated, protocol.EventCommentCreated, protocol.EventLabelCreated} {
		if !sliceHas(got, want) {
			t.Fatalf("in-scope %s missing, got %v", want, got)
		}
	}

	// The unrestricted owner still gets the whole workspace.
	owner := s.dial(t, s.adminToken)
	publish(protocol.EventIssueCreated, s.outIssue, s.outProj)
	if got := owner.settle(600 * time.Millisecond); !sliceHas(got, protocol.EventIssueCreated) {
		t.Fatalf("owner lost workspace events: %v", got)
	}
}

// A confined member cannot subscribe themselves into the workspace room.
func TestConfinedMember_CannotSubscribeToWorkspaceRoom(t *testing.T) {
	s := newConfinedStack(t)
	conn := s.dial(t, s.token)
	if err := conn.conn.WriteJSON(map[string]string{"type": "subscribe", "scope": realtime.ScopeWorkspace, "id": s.wsID}); err != nil {
		t.Fatal(err)
	}
	s.bus.Publish(events.Event{Type: protocol.EventIssueCreated, WorkspaceID: s.wsID, Payload: map[string]any{"issue": map[string]any{"id": s.outIssue, "project_id": s.outProj}}})
	got := conn.settle(500 * time.Millisecond)
	if sliceHas(got, protocol.EventIssueCreated) {
		t.Fatalf("workspace subscribe leaked content: %v", got)
	}
}

// Changing a member's grants drops their socket, and the reconnect lands in the
// rooms of the new grants.
func TestConfinedMember_GrantChangeResetsSocket(t *testing.T) {
	s := newConfinedStack(t)
	conn := s.dial(t, s.token)

	code, body := s.call(t, s.adminToken, "GET", "/api/workspaces/"+s.wsID+"/members", nil)
	if code != 200 {
		t.Fatalf("list members: %d %s", code, body)
	}
	var members []struct {
		ID     string `json:"id"`
		UserID string `json:"user_id"`
	}
	_ = json.Unmarshal(body, &members)
	var memberID string
	for _, m := range members {
		if strings.EqualFold(m.UserID, s.userID) {
			memberID = m.ID
		}
	}
	if memberID == "" {
		t.Fatal("confined member not listed")
	}
	if code, body := s.call(t, s.adminToken, "PATCH", "/api/workspaces/"+s.wsID+"/members/"+memberID,
		map[string]any{"access_scope": "project", "project_ids": []string{s.outProj}}); code != 200 {
		t.Fatalf("update member: %d %s", code, body)
	}
	if !conn.isClosed(3 * time.Second) {
		t.Fatal("socket stayed open after the grant changed")
	}

	fresh := s.dial(t, s.token)
	s.bus.Publish(events.Event{Type: protocol.EventIssueCreated, WorkspaceID: s.wsID, Payload: map[string]any{"issue": map[string]any{"id": s.inIssue, "project_id": s.inProject}}})
	s.bus.Publish(events.Event{Type: protocol.EventIssueUpdated, WorkspaceID: s.wsID, Payload: map[string]any{"issue": map[string]any{"id": s.outIssue, "project_id": s.outProj}}})
	got := fresh.settle(600 * time.Millisecond)
	if sliceHas(got, protocol.EventIssueCreated) {
		t.Fatalf("revoked project still delivers: %v", got)
	}
	if !sliceHas(got, protocol.EventIssueUpdated) {
		t.Fatalf("newly granted project not delivered: %v", got)
	}
}

// Deleting a project closes the sockets of everyone who held a grant on it.
func TestConfinedMember_DeletingProjectResetsSocket(t *testing.T) {
	s := newConfinedStack(t)
	conn := s.dial(t, s.token)
	if code, body := s.call(t, s.adminToken, "DELETE", "/api/projects/"+s.inProject, nil); code != http.StatusNoContent {
		t.Fatalf("delete project: %d %s", code, body)
	}
	if !conn.isClosed(3 * time.Second) {
		t.Fatal("socket stayed open after its project was deleted")
	}
}

// Inbox: only notifications about granted-project issues are listed, counted,
// pushed and actionable.
func TestConfinedMember_InboxIsScoped(t *testing.T) {
	s := newConfinedStack(t)
	fx := s.fx
	mk := func(issueID, title string) string {
		cols := testutil.Cols{"workspace_id": s.wsID, "recipient_type": "member", "recipient_id": s.userID,
			"type": "mentioned", "severity": "info", "title": title}
		if issueID != "" {
			cols["issue_id"] = issueID
		}
		return fx.Insert(t, "inbox_item", cols)
	}
	inItem := mk(s.inIssue, "in-scope note")
	outItem := mk(s.outIssue, "out-of-scope note")
	noIssueItem := mk("", "workspace note")

	code, body := s.call(t, s.token, "GET", "/api/inbox", nil)
	if code != 200 {
		t.Fatalf("list inbox: %d %s", code, body)
	}
	text := string(body)
	if !strings.Contains(text, inItem) || strings.Contains(text, outItem) || strings.Contains(text, noIssueItem) {
		t.Fatalf("inbox not scoped: %s", text)
	}
	if code, body := s.call(t, s.token, "GET", "/api/inbox/unread-count", nil); code != 200 || !strings.Contains(string(body), `"count":1`) {
		t.Fatalf("unread count = %d %s, want 1", code, body)
	}
	if code, _ := s.call(t, s.token, "POST", "/api/inbox/"+outItem+"/read", nil); code != http.StatusNotFound {
		t.Fatalf("marking an out-of-scope item read = %d, want 404", code)
	}
	if code, _ := s.call(t, s.token, "POST", "/api/inbox/"+inItem+"/read", nil); code != 200 {
		t.Fatalf("marking an in-scope item read = %d, want 200", code)
	}
	for _, path := range []string{"/api/inbox/mark-all-read", "/api/inbox/archive-all", "/api/inbox/archive-completed"} {
		if code, _ := s.call(t, s.token, "POST", path, nil); code != http.StatusForbidden {
			t.Fatalf("%s = %d, want 403", path, code)
		}
	}

	// Archived views are scoped too.
	arch := fx.Insert(t, "inbox_item", testutil.Cols{"workspace_id": s.wsID, "recipient_type": "member", "recipient_id": s.userID,
		"type": "mentioned", "severity": "info", "title": "arch out", "issue_id": s.outIssue, "archived": true})
	for _, path := range []string{"/api/inbox/archived", "/api/inbox/archived/page"} {
		code, body := s.call(t, s.token, "GET", path, nil)
		if code != 200 || strings.Contains(string(body), arch) {
			t.Fatalf("%s leaked an out-of-scope archived item: %d %s", path, code, body)
		}
	}

	// Realtime: the push for an out-of-scope issue never reaches the socket.
	conn := s.dial(t, s.token)
	push := func(issueID string) {
		s.bus.Publish(events.Event{Type: protocol.EventInboxNew, WorkspaceID: s.wsID, Payload: map[string]any{"item": map[string]any{
			"id": "x", "recipient_id": s.userID, "issue_id": issueID, "title": "secret title"}}})
	}
	push(s.outIssue)
	if got := conn.settle(400 * time.Millisecond); sliceHas(got, protocol.EventInboxNew) {
		t.Fatalf("inbox push for an out-of-scope issue reached the socket: %v", got)
	}
	push(s.inIssue)
	if got := conn.settle(600 * time.Millisecond); !sliceHas(got, protocol.EventInboxNew) {
		t.Fatalf("inbox push for an in-scope issue was dropped: %v", got)
	}
}

// The workflow brief names every step's handler, so a confined member's
// timeline and live frames never carry it.
func TestConfinedMember_HandoffBriefIsRedacted(t *testing.T) {
	s := newConfinedStack(t)
	fx := s.fx
	details := `{"from":"todo","to":"in_review","handoff_workflow":"Review","handoff_to_id":"abc","handoff_note":"Statuses: - hands off to Secret Agent"}`
	fx.Insert(t, "activity_log", testutil.Cols{"workspace_id": s.wsID, "issue_id": s.inIssue, "actor_type": "member",
		"actor_id": testUserID, "action": "status_changed", "details": details})

	code, body := s.call(t, s.token, "GET", "/api/issues/"+s.inIssue+"/timeline", nil)
	if code != 200 || strings.Contains(string(body), "Secret Agent") || strings.Contains(string(body), "handoff_note") {
		t.Fatalf("confined timeline carries the brief: %d %s", code, body)
	}
	if !strings.Contains(string(body), "handoff_workflow") {
		t.Fatalf("the rest of the activity should survive redaction: %s", body)
	}
	code, body = s.call(t, s.adminToken, "GET", "/api/issues/"+s.inIssue+"/timeline", nil)
	if code != 200 || !strings.Contains(string(body), "Secret Agent") {
		t.Fatalf("owner must still see the brief: %d %s", code, body)
	}

	conn := s.dial(t, s.token)
	s.bus.Publish(events.Event{Type: protocol.EventActivityCreated, WorkspaceID: s.wsID, Payload: map[string]any{
		"issue_id": s.inIssue,
		"entry":    map[string]any{"type": "activity", "details": map[string]any{"handoff_note": "hands off to Secret Agent", "to": "x"}},
	}})
	conn.wait(t, protocol.EventActivityCreated, 2*time.Second)
	raw := conn.rawText()
	if strings.Contains(raw, "Secret Agent") || strings.Contains(raw, "handoff_note") {
		t.Fatalf("live frame carries the brief: %s", raw)
	}
	if !strings.Contains(raw, `"to":"x"`) {
		t.Fatalf("the rest of the frame should survive: %s", raw)
	}
}

// Comments, attachments and run transcripts of an issue outside the grants are
// as invisible as the issue itself, through the real middleware.
func TestConfinedMember_CommentAttachmentAndTranscriptAreScoped(t *testing.T) {
	s := newConfinedStack(t)
	fx := s.fx

	inComment := fx.Comment(t, s.inIssue, "mine")
	outComment := fx.Comment(t, s.outIssue, "not mine")
	att := func(issueID, name string) string {
		return fx.Insert(t, "attachment", testutil.Cols{"workspace_id": s.wsID, "issue_id": issueID,
			"uploader_type": "member", "uploader_id": testUserID, "filename": name,
			"url": "https://example.test/" + name, "content_type": "image/png", "size_bytes": 1})
	}
	inAtt, outAtt := att(s.inIssue, "in.png"), att(s.outIssue, "out.png")

	rt := fx.Runtime(t, "confined-rt-"+time1())
	agent := fx.Agent(t, "confined-agent-"+time1(), rt)
	inTask := fx.Task(t, agent, testutil.Cols{"issue_id": s.inIssue, "status": "completed", "runtime_id": rt})
	outTask := fx.Task(t, agent, testutil.Cols{"issue_id": s.outIssue, "status": "completed", "runtime_id": rt})

	for _, tc := range []struct {
		name, method, path string
		want               int
	}{
		// The comment was written by someone else: in scope the member reaches the
		// handler and is refused for authorship, out of scope the row does not exist.
		{"in-scope comment", "PUT", "/api/comments/" + inComment, 403},
		{"out-of-scope comment", "PUT", "/api/comments/" + outComment, 404},
		{"in-scope attachment", "GET", "/api/attachments/" + inAtt, 200},
		{"out-of-scope attachment", "GET", "/api/attachments/" + outAtt, 404},
		{"in-scope transcript", "GET", "/api/tasks/" + inTask + "/messages", 200},
		{"out-of-scope transcript", "GET", "/api/tasks/" + outTask + "/messages", 404},
		{"task cancel is not on the allow-list", "POST", "/api/tasks/" + inTask + "/cancel", 403},
	} {
		code, body := s.call(t, s.token, tc.method, tc.path, map[string]any{"content": "x"})
		if code != tc.want {
			t.Errorf("%s: %s %s = %d, want %d (%s)", tc.name, tc.method, tc.path, code, tc.want, body)
		}
	}
}

// Project search is filtered inside the query, so a page is never short with
// projects the member cannot open.
func TestConfinedMember_ProjectSearchIsScopedAndPaginatesExactly(t *testing.T) {
	s := newConfinedStack(t)
	tag := "zzsearch" + time1()
	// Three granted projects among six, with out-of-scope ones sorting between
	// them: a post-filter over a page of 2 would return short pages.
	var granted []string
	for i := 0; i < 3; i++ {
		granted = append(granted, s.fx.Project(t, tag+" granted "+string(rune('a'+i))))
		s.fx.Project(t, tag+" hidden "+string(rune('a'+i)))
	}
	for _, id := range granted {
		s.fx.Exec(t, `INSERT INTO project_member (project_id, user_id, workspace_id) VALUES ($1,$2,$3)`, id, s.userID, s.wsID)
	}

	type page struct {
		Projects []struct {
			ID    string `json:"id"`
			Title string `json:"title"`
		} `json:"projects"`
	}
	var seen []string
	for offset := 0; offset < 4; offset += 2 {
		code, body := s.call(t, s.token, "GET", "/api/projects/search?q="+tag+"&limit=2&offset="+itoa(offset), nil)
		if code != 200 {
			t.Fatalf("search: %d %s", code, body)
		}
		var p page
		if err := json.Unmarshal(body, &p); err != nil {
			t.Fatal(err)
		}
		wantLen := 2
		if offset == 2 {
			wantLen = 1
		}
		if len(p.Projects) != wantLen {
			t.Fatalf("offset %d returned %d projects, want %d: %s", offset, len(p.Projects), wantLen, body)
		}
		for _, pr := range p.Projects {
			if strings.Contains(pr.Title, "hidden") {
				t.Fatalf("search returned an out-of-scope project: %s", pr.Title)
			}
			seen = append(seen, pr.ID)
		}
	}
	if len(seen) != 3 {
		t.Fatalf("paging yielded %d projects, want 3", len(seen))
	}
	// The owner is unaffected.
	code, body := s.call(t, s.adminToken, "GET", "/api/projects/search?q="+tag, nil)
	if code != 200 || !strings.Contains(string(body), "hidden") {
		t.Fatalf("owner search must see every project: %d %s", code, body)
	}
}

func itoa(n int) string { return strconv.Itoa(n) }
