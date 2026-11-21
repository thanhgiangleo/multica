package main

import (
	"context"

	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/zbs/credential"
)

// IsShadowUser lets the WebSocket hub reject a channel shadow account's PAT.
// An unparsable id or a lookup error fails closed.
func (pr *patResolver) IsShadowUser(ctx context.Context, userID string) (bool, error) {
	id, err := util.ParseUUID(userID)
	if err != nil {
		return true, err
	}
	return credential.ShadowStatus(ctx, pr.queries, id)
}
