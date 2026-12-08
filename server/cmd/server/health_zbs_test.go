package main

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

type stubSplitReadinessDB struct{ upstreamCount, zbsCount int }

func (s *stubSplitReadinessDB) Ping(context.Context) error { return nil }

func (s *stubSplitReadinessDB) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	if strings.Contains(sql, "schema_migrations_zbs") {
		return stubRow{appliedCount: s.zbsCount}
	}
	return stubRow{appliedCount: s.upstreamCount}
}

func TestServerHealthReadyRequiresZBSMigrations(t *testing.T) {
	for _, tc := range []struct {
		zbsApplied int
		wantCode   int
		wantCheck  string
	}{
		{0, http.StatusServiceUnavailable, "out_of_date"},
		{1, http.StatusOK, "ok"},
	} {
		h := &serverHealth{
			db:                    &stubSplitReadinessDB{upstreamCount: 1, zbsCount: tc.zbsApplied},
			requiredMigrations:    []string{"001_upstream"},
			requiredZBSMigrations: []string{"001_zbs"},
		}
		resp, code := h.computeReadiness(context.Background())
		if code != tc.wantCode || resp.Checks.Migrations != tc.wantCheck {
			t.Fatalf("zbs applied=%d: code=%d check=%q, want %d %q", tc.zbsApplied, code, resp.Checks.Migrations, tc.wantCode, tc.wantCheck)
		}
	}
}
