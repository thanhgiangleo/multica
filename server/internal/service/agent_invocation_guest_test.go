package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type fakeInvocationTargets struct {
	targets []db.AgentInvocationTarget
	err     error
	calls   int
}

func (f *fakeInvocationTargets) ListAgentInvocationTargets(context.Context, pgtype.UUID) ([]db.AgentInvocationTarget, error) {
	f.calls++
	return f.targets, f.err
}

func TestGuestMayInvokeAgent(t *testing.T) {
	agentWorkspace := pgtype.UUID{Bytes: [16]byte{15: 1}, Valid: true}
	otherWorkspace := pgtype.UUID{Bytes: [16]byte{15: 2}, Valid: true}
	workspace := db.AgentInvocationTarget{TargetType: "workspace", TargetID: agentWorkspace}
	foreignWorkspace := db.AgentInvocationTarget{TargetType: "workspace", TargetID: otherWorkspace}
	member := db.AgentInvocationTarget{TargetType: "member"}
	cases := []struct {
		name    string
		mode    string
		targets []db.AgentInvocationTarget
		want    bool
	}{
		{"private agent refuses guests", "private", []db.AgentInvocationTarget{workspace}, false},
		{"shared with the whole workspace admits guests", "public_to", []db.AgentInvocationTarget{workspace}, true},
		{"shared with selected members refuses guests", "public_to", []db.AgentInvocationTarget{member}, false},
		{"public_to with no targets refuses guests", "public_to", nil, false},
		{"workspace target alongside members admits guests", "public_to", []db.AgentInvocationTarget{member, workspace}, true},
		{"another workspace's target refuses guests", "public_to", []db.AgentInvocationTarget{foreignWorkspace}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := &fakeInvocationTargets{targets: tc.targets}
			got, err := GuestMayInvokeAgent(context.Background(), q, db.Agent{PermissionMode: tc.mode, WorkspaceID: agentWorkspace})
			if err != nil || got != tc.want {
				t.Fatalf("GuestMayInvokeAgent = %v, %v; want %v, nil", got, err, tc.want)
			}
			if tc.mode == "private" && q.calls != 0 {
				t.Fatalf("private agent should not read targets, read %d times", q.calls)
			}
		})
	}
}

func TestGuestMayInvokeAgentKeepsLookupErrorsApartFromDenials(t *testing.T) {
	q := &fakeInvocationTargets{err: errors.New("db down")}
	got, err := GuestMayInvokeAgent(context.Background(), q, db.Agent{PermissionMode: "public_to"})
	if err == nil || got {
		t.Fatalf("GuestMayInvokeAgent = %v, %v; want false with an error", got, err)
	}
}
