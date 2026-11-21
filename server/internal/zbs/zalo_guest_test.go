package zbs

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/handler"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestZaloGuestEndpointsDisabledWithoutService(t *testing.T) {
	h := New(&handler.Handler{})
	for name, handle := range map[string]http.HandlerFunc{
		"issue": h.IssueZaloGuestInvite, "list invites": h.ListZaloGuestInvites,
		"revoke invite": h.RevokeZaloGuestInvite, "list guests": h.ListZaloGuests,
		"revoke guest": h.RevokeZaloGuest,
	} {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handle(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusForbidden)
			}
		})
	}
}

func TestZaloGuestInviteResponseNeverExposesCodeHash(t *testing.T) {
	now := pgtype.Timestamptz{Time: time.Unix(1_700_000_000, 0), Valid: true}
	body, err := json.Marshal(toZaloGuestInviteResponse(db.ZaloGuestInvite{
		ID: parseUUID("00000000-0000-0000-0000-000000000001"), Alias: "Lan",
		CodeHash: "secret-hash-value", CreatedAt: now, ExpiresAt: now,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), "secret-hash-value") || strings.Contains(string(body), "code_hash") {
		t.Fatalf("invite response leaked hash: %s", body)
	}
}
