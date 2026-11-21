package main

import "context"

// zbs: fork migrations are tracked in schema_migrations_zbs.
const zbsReadinessQuery = `SELECT COUNT(*) FROM schema_migrations_zbs WHERE version = ANY($1)`

// zbsMigrationsCheck returns "" when every fork migration this binary needs is
// applied, otherwise the readiness "migrations" value to report.
func (h *serverHealth) zbsMigrationsCheck(ctx context.Context) string {
	if len(h.requiredZBSMigrations) == 0 {
		return ""
	}
	var applied int
	if err := h.db.QueryRow(ctx, zbsReadinessQuery, h.requiredZBSMigrations).Scan(&applied); err != nil {
		return "error"
	}
	if applied < len(h.requiredZBSMigrations) {
		return "out_of_date"
	}
	return ""
}
