package middleware

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/multica-ai/multica/server/internal/auth"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// userLookupDB answers every QueryRow as a GetUser lookup: err, or a user row
// whose zbs_is_shadow (the only bool column) is shadow. calls counts lookups.
type userLookupDB struct {
	err    error
	shadow bool
	calls  atomic.Int32
}

func (f *userLookupDB) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errors.New("unexpected Exec")
}

func (f *userLookupDB) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	return nil, errors.New("unexpected Query")
}

func (f *userLookupDB) QueryRow(context.Context, string, ...interface{}) pgx.Row {
	f.calls.Add(1)
	return userLookupRow{f}
}

type userLookupRow struct{ f *userLookupDB }

func (r userLookupRow) Scan(dest ...any) error {
	if r.f.err != nil {
		return r.f.err
	}
	for _, d := range dest {
		if b, ok := d.(*bool); ok {
			*b = r.f.shadow
		}
	}
	return nil
}

const shadowTestUserID = "11111111-1111-1111-1111-111111111111"

func TestRejectShadowCredential(t *testing.T) {
	cases := []struct {
		name       string
		fake       *userLookupDB
		wantReject bool
		wantStatus int
	}{
		{"real user passes", &userLookupDB{}, false, 0},
		{"shadow user is 401", &userLookupDB{shadow: true}, true, http.StatusUnauthorized},
		{"missing user is 401", &userLookupDB{err: pgx.ErrNoRows}, true, http.StatusUnauthorized},
		{"db error is 503, never authenticated", &userLookupDB{err: errors.New("connection reset")}, true, http.StatusServiceUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "/api/me", nil)
			got := rejectShadowCredential(w, r, db.New(tc.fake), shadowTestUserID)
			if got != tc.wantReject {
				t.Fatalf("reject = %v, want %v", got, tc.wantReject)
			}
			if tc.wantReject && w.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", w.Code, tc.wantStatus)
			}
		})
	}
}

// A DB blip during the JWT shadow check must not look like a bad credential:
// desktop clients drop their session on 401.
func TestAuth_JWTUserLookupErrorIs503(t *testing.T) {
	claims := validClaims()
	claims["sub"] = shadowTestUserID
	token := generateToken(claims, auth.JWTSecret())
	fake := &userLookupDB{err: errors.New("connection reset")}
	reached := false
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reached = true })

	for name, mw := range map[string]func(http.Handler) http.Handler{
		"auth":        Auth(db.New(fake), nil, nil, nil),
		"daemon_auth": DaemonAuth(db.New(fake), nil, nil, nil),
	} {
		t.Run(name, func(t *testing.T) {
			reached = false
			req := httptest.NewRequest(http.MethodGet, "/api/me", nil)
			req.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			mw(next).ServeHTTP(w, req)
			if w.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503: %s", w.Code, w.Body.String())
			}
			if reached {
				t.Fatal("request authenticated despite an unknown shadow status")
			}
		})
	}
}

// A PAT cache hit carries the non-shadow verdict, so it skips the user lookup.
func TestAuth_PATCacheHitSkipsShadowLookup(t *testing.T) {
	rdb := newRedisTestClient(t)
	cache := auth.NewPATCache(rdb)
	const rawToken = "mul_shadow_verdict_cache_hit"
	cache.Set(context.Background(), auth.HashToken(rawToken), shadowTestUserID, auth.AuthCacheTTL)
	fake := &userLookupDB{err: errors.New("must not be called")}

	for name, mw := range map[string]func(http.Handler) http.Handler{
		"auth":        Auth(db.New(fake), cache, nil, nil),
		"daemon_auth": DaemonAuth(db.New(fake), cache, nil, nil),
	} {
		t.Run(name, func(t *testing.T) {
			var gotUserID string
			next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotUserID = r.Header.Get("X-User-ID")
			})
			req := httptest.NewRequest(http.MethodGet, "/api/me", nil)
			req.Header.Set("Authorization", "Bearer "+rawToken)
			w := httptest.NewRecorder()
			mw(next).ServeHTTP(w, req)
			if w.Code != http.StatusOK || gotUserID != shadowTestUserID {
				t.Fatalf("status %d user %q, want 200 %q", w.Code, gotUserID, shadowTestUserID)
			}
		})
	}
	if n := fake.calls.Load(); n != 0 {
		t.Fatalf("cache hit ran %d user lookups, want 0", n)
	}
}
