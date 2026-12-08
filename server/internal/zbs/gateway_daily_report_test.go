package zbs

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/util"
)

func syntheticDaily() dailyReport {
	return dailyReport{Version: 1, RequestID: dailyRequestID("2026-10-27"), Cutoff: "2026-10-27", Scope: "providers-only", Timezone: "UTC", Status: "COMPLETED", SnapshotAt: "2026-10-28T00:30:33Z", Providers: map[string]map[string]string{
		"OpenRouter": {"tokens_total": "17", "usage_usd_credits": "0.123456"},
		"Anthropic":  {"tokens_total": "15", "usage_input_tokens_no_cache": "1", "usage_input_tokens_cache_write_5m": "2", "usage_input_tokens_cache_write_1h": "3", "usage_input_tokens_cache_read": "4", "usage_output_tokens": "5", "cost_usd": "0.654321", "web_search_count": "9"},
	}}
}

func TestDailyPinnedIdentityIsFRIDAY(t *testing.T) {
	if dailyLeader != "0e258ae4-dc6d-4c42-a7b2-868307f7f3d5" || dailyLeader == "b1e6a4c6-04d2-4c35-bdc8-4d3e9e487f67" {
		t.Fatalf("leader is %s, want FRIDAY", dailyLeader)
	}
	for name, got := range map[string]string{
		"collector": dailyCollector,
		"pilot":     dailyPilot,
		"owner":     dailyOwner,
		"workspace": dailyWorkspace,
	} {
		if _, err := util.ParseUUID(got); err != nil {
			t.Fatalf("%s is not a UUID: %s", name, got)
		}
	}
	if dailyCollector != "a3b64806-1822-41ae-ae41-3d5a3d5c5aa1" || dailyPilot != "db618b82-cc3b-48df-98e8-c5a39c5a3149" ||
		dailyOwner != "dab7ff15-0909-407f-9b0d-d92076dfb1e9" || dailyWorkspace != "e1db11a9-5cde-4e2d-91ab-5220c9b94740" {
		t.Fatal("collector, pilot, owner, or workspace identity changed")
	}
	if got := dailyRequestID("2026-10-27"); got != "e3f1b322-89fd-5d87-bace-e438f62f72a2" {
		t.Fatalf("request ID changed: %s", got)
	}
}

func TestDailyDeliveryBindsFRIDAYTaskAndTarget(t *testing.T) {
	p := syntheticDaily()
	issueID := "22222222-2222-4222-8222-222222222222"
	db := &dailyTestDB{rows: []dailyTestRow{
		{values: []any{issueID, dailyTestIssue(p)}},
		{values: []any{json.RawMessage(`{}`), "123"}},
		{values: []any{"sending"}},
	}}
	sender := &dailyTestSender{}
	response := httptest.NewRecorder()
	New(&handler.Handler{DB: db, TelegramDailySender: sender}).DeliverGatewayDailyReport(response, dailyTestRequest(t, p))
	if response.Code != 200 || sender.calls != 1 {
		t.Fatalf("status %d calls %d", response.Code, sender.calls)
	}
	taskID, _ := util.ParseUUID("11111111-1111-4111-8111-111111111111")
	if len(db.args) != 4 {
		t.Fatalf("unexpected DB calls: %d", len(db.args))
	}
	if !strings.Contains(db.calls[0], "FROM agent_task_queue t") || !strings.Contains(db.calls[0], "i.creator_id=$4::uuid") {
		t.Fatal("issue query missing collector creator check")
	}
	if want := []any{taskID, dailyWorkspace, dailyLeader, dailyCollector}; !reflect.DeepEqual(db.args[0], want) {
		t.Fatalf("issue query args %+v, want %+v", db.args[0], want)
	}
	if db.calls[1] != dailyTargetSQL {
		t.Fatal("target query is not the verified rule SQL")
	}
	if want := []any{dailyWorkspace, dailyLeader, dailyOwner}; !reflect.DeepEqual(db.args[1], want) {
		t.Fatalf("target query args %+v, want %+v", db.args[1], want)
	}
	if want := []any{dailyWorkspace, p.RequestID, issueID, p.Cutoff, dailyReportDigest(p)}; !reflect.DeepEqual(db.args[2], want) {
		t.Fatalf("claim args %+v, want %+v", db.args[2], want)
	}
	if len(db.calls) != 4 || !strings.Contains(db.calls[2], "'sending'") {
		t.Fatal("claim did not use sending state")
	}
	if want := []any{dailyWorkspace, p.RequestID, "sent", int64(7)}; !reflect.DeepEqual(db.args[3], want) || !strings.Contains(db.calls[3], "UPDATE zbs_gateway_daily_telegram_delivery") {
		t.Fatalf("delivery update args %+v, want %+v", db.args[3], want)
	}
}

func TestDailyRuleBindsFRIDAY(t *testing.T) {
	installationText := "33333333-3333-4333-8333-333333333333"
	installation, _ := util.ParseUUID(installationText)
	db := &dailyTestDB{rows: []dailyTestRow{{values: []any{true}}}}
	h := New(&handler.Handler{DB: db, TelegramDailySender: &dailyTestSender{}})
	request := httptest.NewRequest(http.MethodPut, "/", strings.NewReader(`{"installation_id":"`+installationText+`","bot_id":"12345","chat_id":"123","enabled":true}`))
	ctx := chi.NewRouteContext()
	ctx.URLParams.Add("id", dailyWorkspace)
	request = request.WithContext(context.WithValue(request.Context(), chi.RouteCtxKey, ctx))
	request.Header.Set("X-User-ID", dailyOwner)
	response := httptest.NewRecorder()
	h.ConfigureGatewayDailyRule(response, request)
	if response.Code != 200 || len(db.args) != 2 {
		t.Fatalf("status %d calls %d", response.Code, len(db.args))
	}
	if want := []any{installation, dailyOwner, dailyLeader, dailyWorkspace, "123", "12345"}; !reflect.DeepEqual(db.args[0], want) {
		t.Fatalf("binding check args %+v, want %+v", db.args[0], want)
	}
	want := []any{dailyWorkspace, dailyOwner, dailyLeader, installation, "12345", "123", true}
	if !reflect.DeepEqual(db.args[1], want) || !strings.Contains(db.calls[1], "INSERT INTO zbs_gateway_daily_telegram_rule") {
		t.Fatalf("rule binding args %+v, want %+v", db.args[1], want)
	}
}

func TestDailyDeliveryRejectsOldULTRONActor(t *testing.T) {
	p := syntheticDaily()
	req := dailyTestRequest(t, p)
	req.Header.Set("X-Agent-ID", "b1e6a4c6-04d2-4c35-bdc8-4d3e9e487f67")
	sender := &dailyTestSender{}
	db := &dailyTestDB{}
	response := httptest.NewRecorder()
	New(&handler.Handler{DB: db, TelegramDailySender: sender}).DeliverGatewayDailyReport(response, req)
	if response.Code != http.StatusForbidden || sender.calls != 0 || len(db.calls) != 0 {
		t.Fatalf("old ULTRON actor accepted: status %d calls %d", response.Code, sender.calls)
	}
}

func TestDailySchemaAndRequestBinding(t *testing.T) {
	now := time.Date(2026, 10, 28, 2, 0, 0, 0, time.UTC)
	if got := dailyRequestID("2026-10-27"); got != "e3f1b322-89fd-5d87-bace-e438f62f72a2" {
		t.Fatalf("UUID5 mismatch: %s", got)
	}
	if err := validateDailyReport(syntheticDaily(), now); err != nil {
		t.Fatal(err)
	}
	cases := []func(*dailyReport){
		func(p *dailyReport) { p.RequestID = dailyRequestID("2026-10-26") },
		func(p *dailyReport) { p.Cutoff = "2026-10-28" },
		func(p *dailyReport) { p.Timezone = "Asia/Ho_Chi_Minh" },
		func(p *dailyReport) { p.Providers["Anthropic"]["tokens_total"] = "99" },
		func(p *dailyReport) { p.Providers["OpenRouter"]["usage_usd_credits"] = "NaN" },
		func(p *dailyReport) { p.Providers["OpenRouter"]["usage_usd_credits"] = "-1" },
		func(p *dailyReport) { p.Providers["OpenRouter"]["tokens_total"] = "1.1" },
		func(p *dailyReport) { p.Providers["Anthropic"]["extra"] = "1" },
		func(p *dailyReport) { p.Status = "BLOCKED"; p.Blocker = "BLOCKED_CREDENTIALS" },
		func(p *dailyReport) { p.SnapshotAt = "2026-10-29T00:00:00Z" },
	}
	for i, mutate := range cases {
		p := syntheticDaily()
		mutate(&p)
		if validateDailyReport(p, now) == nil {
			t.Fatalf("accepted invalid case %d", i)
		}
	}
	blocked := dailyReport{Version: 1, RequestID: dailyRequestID("2026-10-27"), Cutoff: "2026-10-27", Timezone: "UTC", Scope: "providers-only", Status: "BLOCKED", Blocker: "BLOCKED_CREDENTIALS"}
	if err := validateDailyReport(blocked, now); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(formatDailyReport(blocked), "0.123456") {
		t.Fatal("blocked report contains figures")
	}
	var p dailyReport
	if decodeDaily([]byte(`{"chat_id":"not allowed"}`), &p) == nil {
		t.Fatal("accepted caller destination")
	}
}

type dailyTestRow struct {
	values []any
	err    error
}

func (r dailyTestRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.values) {
		return errors.New("scan arity")
	}
	for i, v := range r.values {
		reflect.ValueOf(dest[i]).Elem().Set(reflect.ValueOf(v))
	}
	return nil
}

type dailyTestDB struct {
	rows    []dailyTestRow
	calls   []string
	args    [][]any
	execErr error
	execTag string
}

func (d *dailyTestDB) QueryRow(_ context.Context, query string, args ...any) pgx.Row {
	d.calls = append(d.calls, query)
	d.args = append(d.args, args)
	if len(d.rows) == 0 {
		return dailyTestRow{err: errors.New("unexpected query")}
	}
	row := d.rows[0]
	d.rows = d.rows[1:]
	return row
}
func (d *dailyTestDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unused")
}
func (d *dailyTestDB) Exec(_ context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	d.calls = append(d.calls, query)
	d.args = append(d.args, args)
	tag := d.execTag
	if tag == "" {
		tag = "UPDATE 1"
	}
	return pgconn.NewCommandTag(tag), d.execErr
}

type dailyTestSender struct {
	calls int
	err   error
}

func (s *dailyTestSender) Send(_ context.Context, _ json.RawMessage, chat int64, text string) (int64, error) {
	s.calls++
	if chat != 123 || !strings.Contains(text, "0,123456") || !strings.Contains(text, "giờ Việt Nam, UTC+7") {
		return 0, errors.New("invalid test routing")
	}
	return 7, s.err
}

func dailyTestRequest(t *testing.T, p dailyReport) *http.Request {
	t.Helper()
	data, _ := json.Marshal(p)
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(string(data)))
	ctx := chi.NewRouteContext()
	ctx.URLParams.Add("id", dailyWorkspace)
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, ctx))
	req.Header.Set("X-Actor-Source", "task_token")
	req.Header.Set("X-Workspace-ID", dailyWorkspace)
	req.Header.Set("X-Agent-ID", dailyLeader)
	req.Header.Set("X-User-ID", dailyOwner)
	req.Header.Set("X-Task-ID", "11111111-1111-4111-8111-111111111111")
	return req
}

func dailyTestIssue(p dailyReport) string {
	body, _ := json.Marshal(map[string]any{"version": 1, "request_id": p.RequestID, "action": "provider-status", "cutoff": p.Cutoff, "scope": "providers-only"})
	return string(body)
}

func TestDailyDeliveryMetadataOnlyAndNoAmbiguousRetry(t *testing.T) {
	for _, sendErr := range []error{nil, &telegram.IssueAlertError{Kind: "delivery-unconfirmed", Unknown: true}, errors.New("private provider body must not leak")} {
		p := syntheticDaily()
		db := &dailyTestDB{rows: []dailyTestRow{
			{values: []any{"22222222-2222-4222-8222-222222222222", dailyTestIssue(p)}},
			{values: []any{json.RawMessage(`{}`), "123"}},
			{values: []any{"sending"}},
		}}
		sender := &dailyTestSender{err: sendErr}
		h := New(&handler.Handler{DB: db, TelegramDailySender: sender})
		response := httptest.NewRecorder()
		h.DeliverGatewayDailyReport(response, dailyTestRequest(t, p))
		if response.Code != 200 || sender.calls != 1 {
			t.Fatalf("status %d calls %d", response.Code, sender.calls)
		}
		if strings.Contains(response.Body.String(), "0.123456") || strings.Contains(response.Body.String(), "0,123456") || strings.Contains(response.Body.String(), "private provider") {
			t.Fatal("private text in response")
		}
		var result dailyDelivery
		if json.Unmarshal(response.Body.Bytes(), &result) != nil {
			t.Fatal("bad response")
		}
		want := "sent"
		if sendErr != nil {
			want = "unknown"
		}
		if result.Delivery != want {
			t.Fatalf("want %s got %s", want, result.Delivery)
		}
		hash := dailyReportDigest(p)
		db.rows = []dailyTestRow{
			{values: []any{"22222222-2222-4222-8222-222222222222", dailyTestIssue(p)}},
			{values: []any{json.RawMessage(`{}`), "123"}},
			{err: pgx.ErrNoRows},
			{values: []any{hash, want, int64(7)}},
		}
		response = httptest.NewRecorder()
		h.DeliverGatewayDailyReport(response, dailyTestRequest(t, p))
		if response.Code != 200 || sender.calls != 1 {
			t.Fatal("duplicate request retried network")
		}
		result = dailyDelivery{}
		if json.Unmarshal(response.Body.Bytes(), &result) != nil || (want != "sent" && result.MessageID != 0) {
			t.Fatal("non-sent response exposed message ID")
		}
	}
}

func TestDailyDeliveryDoesNotClaimSentWithoutPersistedOutcome(t *testing.T) {
	p := syntheticDaily()
	db := &dailyTestDB{execTag: "UPDATE 0", rows: []dailyTestRow{
		{values: []any{"22222222-2222-4222-8222-222222222222", dailyTestIssue(p)}},
		{values: []any{json.RawMessage(`{}`), "123"}},
		{values: []any{"sending"}},
	}}
	sender := &dailyTestSender{}
	response := httptest.NewRecorder()
	New(&handler.Handler{DB: db, TelegramDailySender: sender}).DeliverGatewayDailyReport(response, dailyTestRequest(t, p))
	var result dailyDelivery
	if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &result) != nil || result.Delivery != "unknown" ||
		result.MessageID != 0 || sender.calls != 1 {
		t.Fatalf("unpersisted send claimed: %s", response.Body.String())
	}
}

func TestDailyRuleDisableDoesNotRequireActiveBotBinding(t *testing.T) {
	db := &dailyTestDB{rows: []dailyTestRow{{values: []any{false}}}}
	h := New(&handler.Handler{DB: db, TelegramDailySender: &dailyTestSender{}})
	request := httptest.NewRequest(http.MethodPut, "/", strings.NewReader(`{"installation_id":"33333333-3333-4333-8333-333333333333","bot_id":"12345","chat_id":"123","enabled":false}`))
	ctx := chi.NewRouteContext()
	ctx.URLParams.Add("id", dailyWorkspace)
	request = request.WithContext(context.WithValue(request.Context(), chi.RouteCtxKey, ctx))
	request.Header.Set("X-User-ID", dailyOwner)
	response := httptest.NewRecorder()
	h.ConfigureGatewayDailyRule(response, request)
	if response.Code != 200 || len(db.calls) != 1 || !strings.Contains(db.calls[0], "SET enabled=false") {
		t.Fatalf("unable to disable revoked binding: %d", response.Code)
	}
}

func TestDailyDeliveryRejectsWrongActorOriginAndTarget(t *testing.T) {
	p := syntheticDaily()
	for _, field := range []string{"X-Actor-Source", "X-Workspace-ID", "X-Agent-ID", "X-User-ID", "X-Task-ID"} {
		req := dailyTestRequest(t, p)
		req.Header.Set(field, "forged")
		sender := &dailyTestSender{}
		h := New(&handler.Handler{TelegramDailySender: sender})
		response := httptest.NewRecorder()
		h.DeliverGatewayDailyReport(response, req)
		if response.Code != 403 || sender.calls != 0 {
			t.Fatalf("accepted wrong %s", field)
		}
	}
	for _, rows := range [][]dailyTestRow{
		{{err: pgx.ErrNoRows}},
		{{values: []any{"22222222-2222-4222-8222-222222222222", `{"version":1}`}}},
		{{values: []any{"22222222-2222-4222-8222-222222222222", dailyTestIssue(p)}}, {err: pgx.ErrNoRows}},
		{{values: []any{"22222222-2222-4222-8222-222222222222", dailyTestIssue(p)}}, {values: []any{json.RawMessage(`{}`), "-123"}}},
	} {
		sender := &dailyTestSender{}
		db := &dailyTestDB{rows: rows}
		response := httptest.NewRecorder()
		New(&handler.Handler{DB: db, TelegramDailySender: sender}).DeliverGatewayDailyReport(response, dailyTestRequest(t, p))
		if sender.calls != 0 {
			t.Fatal("sent without verified issue or private target")
		}
	}
}
