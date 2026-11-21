package senderpolicy

import (
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/agentaccess"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// MemberMayInvoke evaluates the shared invocation policy for a verified
// workspace member. Callers must check membership and load targets first.
func MemberMayInvoke(agent db.Agent, targets []db.AgentInvocationTarget, actorID, workspaceID pgtype.UUID) bool {
	policyTargets := make([]agentaccess.InvocationTarget, 0, len(targets))
	for _, target := range targets {
		policyTargets = append(policyTargets, agentaccess.InvocationTarget{
			Type: target.TargetType,
			ID:   util.UUIDToString(target.TargetID),
		})
	}
	return agentaccess.CanInvoke(agentaccess.InvocationInput{
		PermissionMode:                 agent.PermissionMode,
		AgentOwnerID:                   util.UUIDToString(agent.OwnerID),
		ActorType:                      "member",
		ActorID:                        util.UUIDToString(actorID),
		WorkspaceID:                    util.UUIDToString(workspaceID),
		EffectiveUserIsWorkspaceMember: true,
		Targets:                        policyTargets,
	})
}
