package senderpolicy

import (
	"testing"

	"github.com/jackc/pgx/v5/pgtype"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func senderID(b byte) pgtype.UUID { return pgtype.UUID{Bytes: [16]byte{b}, Valid: true} }

func TestMemberMayInvoke(t *testing.T) {
	owner, member, other, workspace := senderID(1), senderID(2), senderID(3), senderID(4)
	agent := db.Agent{OwnerID: owner, PermissionMode: "private"}
	tests := []struct {
		name    string
		actor   pgtype.UUID
		targets []db.AgentInvocationTarget
		mode    string
		want    bool
	}{
		{"owner private", owner, nil, "private", true},
		{"other private", member, nil, "private", false},
		{"member target", member, []db.AgentInvocationTarget{{TargetType: "member", TargetID: member}}, "public_to", true},
		{"workspace target", member, []db.AgentInvocationTarget{{TargetType: "workspace", TargetID: workspace}}, "public_to", true},
		{"different member", other, []db.AgentInvocationTarget{{TargetType: "member", TargetID: member}}, "public_to", false},
		{"team inert", member, []db.AgentInvocationTarget{{TargetType: "team", TargetID: member}}, "public_to", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			agent.PermissionMode = tt.mode
			if got := MemberMayInvoke(agent, tt.targets, tt.actor, workspace); got != tt.want {
				t.Fatalf("MemberMayInvoke = %v, want %v", got, tt.want)
			}
		})
	}
}
