package zalo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/util/secretbox"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// fakeZaloInstallQueries records the install/revoke calls that decide whether
// guest access survives. The DB-backed swap test proves the SQL itself.
type fakeZaloInstallQueries struct {
	listed       []db.ChannelInstallation
	cleared      []pgtype.UUID
	statusParams db.SetChannelInstallationStatusParams
	statusErr    error
	inviteCalls  []db.RevokeOpenZaloGuestInvitesForInstallationParams
	grantCalls   []db.RevokeZaloGuestGrantsForInstallationParams
	inviteErr    error
	grantErr     error
}

func (f *fakeZaloInstallQueries) WithTx(pgx.Tx) installQueries { return f }
func (f *fakeZaloInstallQueries) LockChannelInstallationAppIDSlot(context.Context, db.LockChannelInstallationAppIDSlotParams) error {
	return nil
}
func (f *fakeZaloInstallQueries) ClearChannelInstallationBotScopedRows(_ context.Context, id pgtype.UUID) (db.ClearChannelInstallationBotScopedRowsRow, error) {
	f.cleared = append(f.cleared, id)
	return db.ClearChannelInstallationBotScopedRowsRow{}, nil
}
func (f *fakeZaloInstallQueries) UpsertChannelInstallation(_ context.Context, p db.UpsertChannelInstallationParams) (db.ChannelInstallation, error) {
	return db.ChannelInstallation{ID: f.listed[0].ID, WorkspaceID: p.WorkspaceID, AgentID: p.AgentID, ChannelType: p.ChannelType, Config: p.Config, Status: "active"}, nil
}
func (f *fakeZaloInstallQueries) ReclaimDeadChannelInstallationByAppID(context.Context, db.ReclaimDeadChannelInstallationByAppIDParams) (pgtype.UUID, error) {
	return pgtype.UUID{}, pgx.ErrNoRows
}
func (f *fakeZaloInstallQueries) GetChannelInstallationOwnerByAppID(context.Context, db.GetChannelInstallationOwnerByAppIDParams) (db.GetChannelInstallationOwnerByAppIDRow, error) {
	return db.GetChannelInstallationOwnerByAppIDRow{}, pgx.ErrNoRows
}
func (f *fakeZaloInstallQueries) ListChannelInstallationsByWorkspace(context.Context, db.ListChannelInstallationsByWorkspaceParams) ([]db.ChannelInstallation, error) {
	return f.listed, nil
}
func (f *fakeZaloInstallQueries) GetChannelInstallationInWorkspace(context.Context, db.GetChannelInstallationInWorkspaceParams) (db.ChannelInstallation, error) {
	return db.ChannelInstallation{}, pgx.ErrNoRows
}
func (f *fakeZaloInstallQueries) SetChannelInstallationStatus(_ context.Context, p db.SetChannelInstallationStatusParams) error {
	f.statusParams = p
	return f.statusErr
}
func (f *fakeZaloInstallQueries) RevokeOpenZaloGuestInvitesForInstallation(_ context.Context, p db.RevokeOpenZaloGuestInvitesForInstallationParams) error {
	f.inviteCalls = append(f.inviteCalls, p)
	return f.inviteErr
}
func (f *fakeZaloInstallQueries) RevokeZaloGuestGrantsForInstallation(_ context.Context, p db.RevokeZaloGuestGrantsForInstallationParams) error {
	f.grantCalls = append(f.grantCalls, p)
	return f.grantErr
}

// fakeZaloInstallTx accepts the raw lock/cleanup statements persistInstall
// issues outside the query interface and records whether anything committed.
type fakeZaloInstallTx struct {
	pgx.Tx
	committed bool
}

func (t *fakeZaloInstallTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.NewCommandTag("SELECT 0"), nil
}
func (t *fakeZaloInstallTx) Commit(context.Context) error   { t.committed = true; return nil }
func (t *fakeZaloInstallTx) Rollback(context.Context) error { return nil }

type fakeZaloInstallTxStarter struct{ tx *fakeZaloInstallTx }

func (f fakeZaloInstallTxStarter) Begin(context.Context) (pgx.Tx, error) { return f.tx, nil }

func newZaloGuestInstallService(t *testing.T, q installQueries, tx *fakeZaloInstallTx) *InstallService {
	t.Helper()
	box, err := secretbox.New(make([]byte, secretbox.KeySize))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := newInstallService(q, fakeZaloInstallTxStarter{tx: tx}, box, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func TestZaloBotSwapKeepsGuestAccessLikeTelegram(t *testing.T) {
	workspaceID, agentID, installationID := mediaTestUUID(1), mediaTestUUID(2), mediaTestUUID(3)
	oldConfig, _ := json.Marshal(installConfig{AppID: "old-bot", Generation: "old-epoch"})
	q := &fakeZaloInstallQueries{listed: []db.ChannelInstallation{{
		ID: installationID, WorkspaceID: workspaceID, AgentID: agentID, Status: "active", Config: oldConfig,
	}}}
	tx := &fakeZaloInstallTx{}
	svc := newZaloGuestInstallService(t, q, tx)

	if _, err := svc.persistInstall(context.Background(), installPersist{
		wsID: workspaceID, agentID: agentID, installerID: mediaTestUUID(4),
		appIDKey: "new-bot", configJSON: []byte(`{"app_id":"new-bot"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if !tx.committed || len(q.cleared) != 1 || q.cleared[0] != installationID {
		t.Fatalf("swap must commit and clear old bot routes: committed=%v cleared=%v", tx.committed, q.cleared)
	}
	if len(q.inviteCalls) != 0 || len(q.grantCalls) != 0 {
		t.Fatalf("bot swap revoked guest access: invites=%v grants=%v", q.inviteCalls, q.grantCalls)
	}
}

func TestZaloUninstallRevokesGuestAccessAtomically(t *testing.T) {
	installationID, actor := mediaTestUUID(3), mediaTestUUID(7)
	q := &fakeZaloInstallQueries{}
	tx := &fakeZaloInstallTx{}
	if err := newZaloGuestInstallService(t, q, tx).Revoke(context.Background(), installationID, actor); err != nil {
		t.Fatal(err)
	}
	if !tx.committed || q.statusParams.ID != installationID || q.statusParams.Status != "revoked" {
		t.Fatalf("revoke committed=%v status=%+v", tx.committed, q.statusParams)
	}
	if len(q.inviteCalls) != 1 || q.inviteCalls[0].InstallationID != installationID || q.inviteCalls[0].RevokedByUserID != actor ||
		len(q.grantCalls) != 1 || q.grantCalls[0].InstallationID != installationID || q.grantCalls[0].RevokedByUserID != actor {
		t.Fatalf("guest cleanup params: invites=%+v grants=%+v", q.inviteCalls, q.grantCalls)
	}

	for _, tc := range []struct {
		name      string
		configure func(*fakeZaloInstallQueries)
	}{
		{"status", func(q *fakeZaloInstallQueries) { q.statusErr = errors.New("status failed") }},
		{"invites", func(q *fakeZaloInstallQueries) { q.inviteErr = errors.New("invites failed") }},
		{"grants", func(q *fakeZaloInstallQueries) { q.grantErr = errors.New("grants failed") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &fakeZaloInstallQueries{}
			tc.configure(q)
			tx := &fakeZaloInstallTx{}
			if err := newZaloGuestInstallService(t, q, tx).Revoke(context.Background(), installationID, actor); err == nil {
				t.Fatal("revoke succeeded after cleanup failure")
			}
			if tx.committed {
				t.Fatal("partial revoke committed")
			}
		})
	}
}
