// Package agentaccess contains channel-agnostic authorization decisions for
// invoking agents. Callers remain responsible for loading trustworthy
// workspace membership and invocation-target data before evaluating a policy.
package agentaccess

type InvocationTarget struct {
	Type string
	ID   string
}

type InvocationInput struct {
	PermissionMode                 string
	AgentOwnerID                   string
	ActorType                      string
	ActorID                        string
	OriginatorUserID               string
	WorkspaceID                    string
	EffectiveUserIsWorkspaceMember bool
	Targets                        []InvocationTarget
}

// CanInvoke applies Multica's agent invocation policy. Private agents are
// owner-only. public_to agents admit workspace members or explicit member
// targets; team targets are intentionally inert until team membership exists.
func CanInvoke(in InvocationInput) bool {
	effectiveUser := in.ActorID
	if in.ActorType != "member" {
		effectiveUser = in.OriginatorUserID
	}

	if effectiveUser != "" && effectiveUser == in.AgentOwnerID {
		return true
	}
	if in.PermissionMode != "public_to" {
		return false
	}

	workspaceBroad := in.ActorType == "agent" || in.ActorType == "system"
	for _, target := range in.Targets {
		switch target.Type {
		case "workspace":
			if target.ID == in.WorkspaceID && (in.EffectiveUserIsWorkspaceMember || workspaceBroad) {
				return true
			}
		case "member":
			if effectiveUser != "" && target.ID == effectiveUser {
				return true
			}
		case "team":
			// Reserved and fail-closed in V1.
		}
	}
	return false
}
