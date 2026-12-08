package realtime

import "context"

// shadowCredential rejects a WebSocket credential that belongs to a channel
// shadow account. A resolver error fails closed.
func shadowCredential(pr PATResolver, ctx context.Context, userID string) bool {
	if pr == nil {
		return false
	}
	shadow, err := pr.IsShadowUser(ctx, userID)
	return err != nil || shadow
}
