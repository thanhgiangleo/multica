package zalo

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type dedupClaimQueries struct {
	dedupQueries
	claim db.ChannelInboundMessageDedup
	err   error
}

func (q dedupClaimQueries) ClaimChannelInboundDedup(context.Context, db.ClaimChannelInboundDedupParams) (db.ChannelInboundMessageDedup, error) {
	return q.claim, q.err
}

type dedupStateTx struct {
	pgx.Tx
	processed bool
	err       error
	rolled    bool
}

func (tx *dedupStateTx) QueryRow(context.Context, string, ...any) pgx.Row {
	return dedupStateRow{tx.processed, tx.err}
}

func (tx *dedupStateTx) Rollback(context.Context) error {
	tx.rolled = true
	return nil
}

type dedupStateRow struct {
	processed bool
	err       error
}

func (r dedupStateRow) Scan(dest ...any) error {
	if r.err == nil {
		*dest[0].(*bool) = r.processed
	}
	return r.err
}

type dedupStateDB struct{ tx *dedupStateTx }

func (d dedupStateDB) Begin(context.Context) (pgx.Tx, error) { return d.tx, nil }

func TestDedupOnlyProcessedClaimsAreDuplicates(t *testing.T) {
	readErr := errors.New("read failed")
	for _, tc := range []struct {
		name      string
		processed bool
		readErr   error
		want      error
	}{
		{"processed", true, nil, engine.ErrDuplicate},
		{"in flight", false, nil, errDedupInFlight},
		{"released between statements", false, pgx.ErrNoRows, errDedupInFlight},
		{"state unavailable", false, readErr, readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx := &dedupStateTx{processed: tc.processed, err: tc.readErr}
			r := &deduper{q: dedupClaimQueries{err: pgx.ErrNoRows}, tx: dedupStateDB{tx}}
			token, err := r.Claim(context.Background(), testUUID(), "chat:message")
			if !errors.Is(err, tc.want) || token.Valid {
				t.Fatalf("claim = %v, %v; want invalid token and %v", token, err, tc.want)
			}
			if !tx.rolled {
				t.Fatal("state read transaction not released")
			}
		})
	}
}

func TestDedupAcquiredClaimDoesNotReadState(t *testing.T) {
	want := testUUID()
	r := &deduper{q: dedupClaimQueries{claim: db.ChannelInboundMessageDedup{ClaimToken: want}}}
	got, err := r.Claim(context.Background(), testUUID(), "chat:message")
	if err != nil || got != want {
		t.Fatalf("claim = %v, %v; want %v", got, err, want)
	}
}

func TestDedupClaimFailureRemainsRetryable(t *testing.T) {
	want := errors.New("claim failed")
	r := &deduper{q: dedupClaimQueries{err: want}}
	_, err := r.Claim(context.Background(), pgtype.UUID{}, "chat:message")
	if !errors.Is(err, want) || errors.Is(err, engine.ErrDuplicate) {
		t.Fatalf("claim failure = %v", err)
	}
}
