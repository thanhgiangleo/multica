package lifecycle

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/zbs/guestpolicy"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type fakeRevoker struct {
	calls []string
	fail  string
}

func (f *fakeRevoker) step(name string) error {
	f.calls = append(f.calls, name)
	if f.fail == name {
		return errors.New(name)
	}
	return nil
}
func (f *fakeRevoker) RevokeOpenTelegramGuestInvitesIssuedBy(context.Context, db.RevokeOpenTelegramGuestInvitesIssuedByParams) error {
	return f.step("telegram invites issued")
}
func (f *fakeRevoker) RevokeOpenZaloGuestInvitesIssuedBy(context.Context, db.RevokeOpenZaloGuestInvitesIssuedByParams) error {
	return f.step("zalo invites issued")
}
func (f *fakeRevoker) RevokeOwnedAgentTelegramGuestGrants(context.Context, db.RevokeOwnedAgentTelegramGuestGrantsParams) ([]db.RevokeOwnedAgentTelegramGuestGrantsRow, error) {
	return []db.RevokeOwnedAgentTelegramGuestGrantsRow{{InstallationID: uuid(1), ShadowUserID: uuid(2), GrantGeneration: 3}}, f.step("telegram grants")
}
func (f *fakeRevoker) RevokeOwnedAgentOpenTelegramGuestInvites(context.Context, db.RevokeOwnedAgentOpenTelegramGuestInvitesParams) error {
	return f.step("telegram owned invites")
}
func (f *fakeRevoker) RevokeOwnedAgentZaloGuestGrants(context.Context, db.RevokeOwnedAgentZaloGuestGrantsParams) ([]db.RevokeOwnedAgentZaloGuestGrantsRow, error) {
	return []db.RevokeOwnedAgentZaloGuestGrantsRow{{InstallationID: uuid(4), ShadowUserID: uuid(5), GrantGeneration: 6}}, f.step("zalo grants")
}
func (f *fakeRevoker) RevokeOwnedAgentOpenZaloGuestInvites(context.Context, db.RevokeOwnedAgentOpenZaloGuestInvitesParams) error {
	return f.step("zalo owned invites")
}

func uuid(b byte) pgtype.UUID { return pgtype.UUID{Bytes: [16]byte{b}, Valid: true} }

func TestRevokeMemberGuestAccess(t *testing.T) {
	f := &fakeRevoker{}
	got, err := RevokeMemberGuestAccess(context.Background(), f, uuid(9), uuid(8), uuid(7))
	if err != nil {
		t.Fatal(err)
	}
	wantCalls := []string{"telegram invites issued", "zalo invites issued", "telegram grants", "telegram owned invites", "zalo grants", "zalo owned invites"}
	if !reflect.DeepEqual(f.calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", f.calls, wantCalls)
	}
	want := []guestpolicy.Grant{{InstallationID: uuid(1), ShadowUserID: uuid(2), Generation: 3}, {InstallationID: uuid(4), ShadowUserID: uuid(5), Generation: 6}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("grants = %#v, want %#v", got, want)
	}
}

func TestRevokeMemberGuestAccessStopsOnError(t *testing.T) {
	f := &fakeRevoker{fail: "zalo grants"}
	if _, err := RevokeMemberGuestAccess(context.Background(), f, uuid(9), uuid(8), uuid(7)); err == nil {
		t.Fatal("expected error")
	}
	if f.calls[len(f.calls)-1] != "zalo grants" {
		t.Fatalf("continued after error: %v", f.calls)
	}
}

type fakeExec struct {
	sql  []string
	args [][]any
}

func (f *fakeExec) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.sql = append(f.sql, sql)
	f.args = append(f.args, args)
	return pgconn.CommandTag{}, nil
}

func TestDeleteWorkspaceData(t *testing.T) {
	f := &fakeExec{}
	if err := DeleteWorkspaceData(context.Background(), f, uuid(1)); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"DELETE FROM zbs_zalo_update_inbox WHERE workspace_id = $1",
		"DELETE FROM zbs_agent_connection_request WHERE workspace_id = $1",
		"DELETE FROM zbs_workflow_version WHERE workspace_id = $1",
		"DELETE FROM zbs_task_model WHERE workspace_id = $1",
	}
	if !reflect.DeepEqual(f.sql, want) || !reflect.DeepEqual(f.args, [][]any{{uuid(1)}, {uuid(1)}, {uuid(1)}, {uuid(1)}}) {
		t.Fatalf("Exec(%q, %#v)", f.sql, f.args)
	}
}
