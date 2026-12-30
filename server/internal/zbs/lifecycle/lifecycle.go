package lifecycle

import (
	"context"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/zbs/guestpolicy"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type MemberGuestRevoker interface {
	RevokeOpenTelegramGuestInvitesIssuedBy(context.Context, db.RevokeOpenTelegramGuestInvitesIssuedByParams) error
	RevokeOpenZaloGuestInvitesIssuedBy(context.Context, db.RevokeOpenZaloGuestInvitesIssuedByParams) error
	RevokeOwnedAgentTelegramGuestGrants(context.Context, db.RevokeOwnedAgentTelegramGuestGrantsParams) ([]db.RevokeOwnedAgentTelegramGuestGrantsRow, error)
	RevokeOwnedAgentOpenTelegramGuestInvites(context.Context, db.RevokeOwnedAgentOpenTelegramGuestInvitesParams) error
	RevokeOwnedAgentZaloGuestGrants(context.Context, db.RevokeOwnedAgentZaloGuestGrantsParams) ([]db.RevokeOwnedAgentZaloGuestGrantsRow, error)
	RevokeOwnedAgentOpenZaloGuestInvites(context.Context, db.RevokeOwnedAgentOpenZaloGuestInvitesParams) error
}

// RevokeMemberGuestAccess runs inside the member-removal transaction. Open
// invites issued by the member stop conferring access; agents owned by the
// member lose every active guest grant and open invite. The returned grants
// are cancelled after commit.
func RevokeMemberGuestAccess(ctx context.Context, q MemberGuestRevoker, workspaceID, userID, revokedBy pgtype.UUID) ([]guestpolicy.Grant, error) {
	if err := q.RevokeOpenTelegramGuestInvitesIssuedBy(ctx, db.RevokeOpenTelegramGuestInvitesIssuedByParams{
		WorkspaceID: workspaceID, IssuedByUserID: userID,
	}); err != nil {
		return nil, err
	}
	if err := q.RevokeOpenZaloGuestInvitesIssuedBy(ctx, db.RevokeOpenZaloGuestInvitesIssuedByParams{
		WorkspaceID: workspaceID, IssuedByUserID: userID,
	}); err != nil {
		return nil, err
	}

	var grants []guestpolicy.Grant
	telegramGrants, err := q.RevokeOwnedAgentTelegramGuestGrants(ctx, db.RevokeOwnedAgentTelegramGuestGrantsParams{
		RevokedByUserID: revokedBy, WorkspaceID: workspaceID, OwnerID: userID,
	})
	if err != nil {
		return nil, err
	}
	for _, g := range telegramGrants {
		grants = append(grants, guestpolicy.Grant{InstallationID: g.InstallationID, ShadowUserID: g.ShadowUserID, Generation: g.GrantGeneration})
	}
	if err := q.RevokeOwnedAgentOpenTelegramGuestInvites(ctx, db.RevokeOwnedAgentOpenTelegramGuestInvitesParams{
		RevokedByUserID: revokedBy, WorkspaceID: workspaceID, OwnerID: userID,
	}); err != nil {
		return nil, err
	}
	zaloGrants, err := q.RevokeOwnedAgentZaloGuestGrants(ctx, db.RevokeOwnedAgentZaloGuestGrantsParams{
		RevokedByUserID: revokedBy, WorkspaceID: workspaceID, OwnerID: userID,
	})
	if err != nil {
		return nil, err
	}
	for _, g := range zaloGrants {
		grants = append(grants, guestpolicy.Grant{InstallationID: g.InstallationID, ShadowUserID: g.ShadowUserID, Generation: g.GrantGeneration})
	}
	if err := q.RevokeOwnedAgentOpenZaloGuestInvites(ctx, db.RevokeOwnedAgentOpenZaloGuestInvitesParams{
		RevokedByUserID: revokedBy, WorkspaceID: workspaceID, OwnerID: userID,
	}); err != nil {
		return nil, err
	}
	return grants, nil
}

type Execer interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

// DeleteWorkspaceData removes fork rows that have no foreign key to the
// workspace. It must run in the workspace deletion transaction.
func DeleteWorkspaceData(ctx context.Context, tx Execer, workspaceID pgtype.UUID) error {
	for _, table := range []string{"zbs_zalo_update_inbox", "zbs_agent_connection_request", "zbs_workflow_version", "zbs_task_model"} {
		if _, err := tx.Exec(ctx, "DELETE FROM "+table+" WHERE workspace_id = $1", workspaceID); err != nil {
			return err
		}
	}
	return nil
}
