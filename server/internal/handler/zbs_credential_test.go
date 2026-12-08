package handler

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/testutil"
)

// Human tokens are never issued to a channel shadow account, and a user that
// no longer exists gets no token either.
func TestCreatePersonalAccessTokenRejectsNonHumanAccounts(t *testing.T) {
	if testHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	suffix := uuid.NewString()[:8]
	shadowID := dbfx.User(t, "PAT shadow "+suffix, "pat-shadow-"+suffix+"@shadow.multica.test", testutil.Cols{"zbs_is_shadow": true})

	for _, tc := range []struct {
		name       string
		userID     string
		wantStatus int
		wantBody   string
	}{
		{"shadow account", shadowID, http.StatusForbidden, auth.TemporarilyDisabledUserError},
		{"missing user", uuid.NewString(), http.StatusUnauthorized, "user not found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbfx.Cleanup(t, `DELETE FROM personal_access_token WHERE user_id = $1`, tc.userID)
			req := newRequest(http.MethodPost, "/api/tokens", map[string]any{"name": "zbs-shadow"})
			req.Header.Set("X-User-ID", tc.userID)
			rec := httptest.NewRecorder()
			testHandler.CreatePersonalAccessToken(rec, req)
			if rec.Code != tc.wantStatus || !strings.Contains(rec.Body.String(), tc.wantBody) {
				t.Fatalf("status=%d body=%s, want %d containing %q", rec.Code, rec.Body.String(), tc.wantStatus, tc.wantBody)
			}
			if n := dbfx.Count(t, `SELECT count(*) FROM personal_access_token WHERE user_id = $1`, tc.userID); n != 0 {
				t.Fatalf("created %d personal access tokens for a non-human account", n)
			}
		})
	}
}

// Channel shadow accounts never sign in: no JWT, no account lookup through a
// reserved address, and no verification code, while SendCode still answers
// with the generic message so the address is not revealed.
func TestShadowAccountsCannotSignIn(t *testing.T) {
	if testHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	ctx := context.Background()
	suffix := uuid.NewString()[:8]
	shadowEmail := "signin-shadow-" + suffix + "@shadow.multica.test"
	reservedEmail := "signin-" + suffix + "@channel.invalid"
	shadowID := dbfx.User(t, "Sign-in shadow "+suffix, shadowEmail, testutil.Cols{"zbs_is_shadow": true})

	shadow, err := testHandler.Queries.GetUser(ctx, parseUUID(shadowID))
	if err != nil {
		t.Fatalf("load shadow user: %v", err)
	}
	if _, err := testHandler.issueJWT(shadow); !errors.Is(err, errShadowLogin) {
		t.Fatalf("issueJWT(shadow) err = %v, want errShadowLogin", err)
	}
	for _, email := range []string{reservedEmail, shadowEmail} {
		if _, _, err := testHandler.findOrCreateUser(ctx, email); !errors.Is(err, errShadowLogin) {
			t.Fatalf("findOrCreateUser(%q) err = %v, want errShadowLogin", email, err)
		}
	}
	if n := dbfx.Count(t, `SELECT count(*) FROM "user" WHERE email = $1`, reservedEmail); n != 0 {
		t.Fatalf("created %d users for a reserved address", n)
	}

	for _, email := range []string{reservedEmail, shadowEmail} {
		dbfx.Cleanup(t, `DELETE FROM verification_code WHERE email = $1`, email)
		req := newRequest(http.MethodPost, "/auth/send-code", map[string]string{"email": email})
		rec := httptest.NewRecorder()
		testHandler.SendCode(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Verification code sent") {
			t.Fatalf("SendCode(%q): status=%d body=%s, want the generic 200", email, rec.Code, rec.Body.String())
		}
		if n := dbfx.Count(t, `SELECT count(*) FROM verification_code WHERE email = $1`, email); n != 0 {
			t.Fatalf("SendCode(%q) stored %d verification codes", email, n)
		}
	}
}

// A workspace never invites a channel shadow account or a reserved address.
func TestCreateInvitationRejectsShadowAccounts(t *testing.T) {
	if testHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	clearInvitationsForTestWorkspace(t)
	useInvitationRateLimiters(t, InvitationRateLimiters{
		Actor:     &stubInvitationRateLimiter{allowed: true},
		Workspace: &stubInvitationRateLimiter{allowed: true},
		Recipient: &stubInvitationRateLimiter{allowed: true},
	})
	suffix := uuid.NewString()[:8]
	shadowEmail := "invite-shadow-" + suffix + "@shadow.multica.test"
	dbfx.User(t, "Invite shadow "+suffix, shadowEmail, testutil.Cols{"zbs_is_shadow": true})

	for _, email := range []string{"invite-" + suffix + "@channel.invalid", shadowEmail} {
		dbfx.Cleanup(t, `DELETE FROM workspace_invitation WHERE invitee_email = $1`, email)
		req := newRequest(http.MethodPost, "/api/workspaces/"+testWorkspaceID+"/members", CreateMemberRequest{Email: email, Role: "member"})
		req = withURLParam(req, "id", testWorkspaceID)
		rec := httptest.NewRecorder()
		testHandler.CreateInvitation(rec, req)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid invitee email") {
			t.Fatalf("invite %q: status=%d body=%s, want 400 invalid invitee email", email, rec.Code, rec.Body.String())
		}
		if n := dbfx.Count(t, `SELECT count(*) FROM workspace_invitation WHERE invitee_email = $1`, email); n != 0 {
			t.Fatalf("invite %q stored %d invitations", email, n)
		}
	}
}
