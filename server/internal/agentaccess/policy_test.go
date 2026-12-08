package agentaccess

import "testing"

func TestCanInvoke(t *testing.T) {
	tests := []struct {
		name string
		in   InvocationInput
		want bool
	}{
		{name: "owner may invoke private agent", in: InvocationInput{PermissionMode: "private", AgentOwnerID: "owner", ActorType: "member", ActorID: "owner"}, want: true},
		{name: "non-owner may not invoke private agent", in: InvocationInput{PermissionMode: "private", AgentOwnerID: "owner", ActorType: "member", ActorID: "member"}},
		{name: "workspace member may invoke workspace-public agent", in: InvocationInput{PermissionMode: "public_to", AgentOwnerID: "owner", ActorType: "member", ActorID: "member", WorkspaceID: "workspace", EffectiveUserIsWorkspaceMember: true, Targets: []InvocationTarget{{Type: "workspace", ID: "workspace"}}}, want: true},
		{name: "outsider may not invoke workspace-public agent", in: InvocationInput{PermissionMode: "public_to", AgentOwnerID: "owner", ActorType: "member", ActorID: "outsider", WorkspaceID: "workspace", Targets: []InvocationTarget{{Type: "workspace", ID: "workspace"}}}},
		{name: "explicit member target may invoke", in: InvocationInput{PermissionMode: "public_to", AgentOwnerID: "owner", ActorType: "member", ActorID: "member", WorkspaceID: "workspace", EffectiveUserIsWorkspaceMember: true, Targets: []InvocationTarget{{Type: "member", ID: "member"}}}, want: true},
		{name: "workspace admin has no private bypass", in: InvocationInput{PermissionMode: "private", AgentOwnerID: "owner", ActorType: "member", ActorID: "admin", EffectiveUserIsWorkspaceMember: true}},
		{name: "team target remains inert", in: InvocationInput{PermissionMode: "public_to", AgentOwnerID: "owner", ActorType: "member", ActorID: "member", WorkspaceID: "workspace", EffectiveUserIsWorkspaceMember: true, Targets: []InvocationTarget{{Type: "team", ID: "team"}}}},
		{name: "system principal may invoke workspace-public agent", in: InvocationInput{PermissionMode: "public_to", AgentOwnerID: "owner", ActorType: "system", WorkspaceID: "workspace", Targets: []InvocationTarget{{Type: "workspace", ID: "workspace"}}}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := CanInvoke(tt.in); got != tt.want {
				t.Fatalf("CanInvoke() = %v, want %v", got, tt.want)
			}
		})
	}
}
