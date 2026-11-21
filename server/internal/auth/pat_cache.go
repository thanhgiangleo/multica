package auth

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

// AuthCacheTTL bounds how long a token-hash lookup stays cached before
// the auth middleware goes back to Postgres. Shared by PATCache and
// DaemonTokenCache so both kinds of token follow the same revocation
// latency contract. Short enough that revocation lag from a missed
// invalidation is bounded; long enough that a high-frequency client
// (CLI, daemon) collapses from one DB round-trip per request to one
// per TTL window.
const AuthCacheTTL = 10 * time.Minute

// patCachePrefix namespaces auth-cache keys away from the realtime relay
// (ws:*) and local-skill (mul:local_skill:*) keys.
const patCachePrefix = "mul:auth:pat:"

// patNonShadowPrefix keys the companion marker that records the token's owner
// was verified as a real (non-shadow) user when the entry was written. It is a
// separate key, not a value encoding, so replicas that only know the plain
// user_id value keep reading patCachePrefix entries unchanged. user.zbs_is_shadow
// is fixed at INSERT and never updated, so the verdict cannot go stale while
// the entry lives.
const patNonShadowPrefix = "mul:auth:patns:"

// PATCache caches resolved PAT lookups in Redis. A nil *PATCache is safe
// to use — every method becomes a no-op or reports a cache miss, and the
// auth middleware degrades to direct DB lookups.
type PATCache struct {
	rdb redis.UniversalClient
}

// NewPATCache returns a cache backed by rdb. Pass nil to disable caching;
// the returned *PATCache is safe to call but never hits Redis.
func NewPATCache(rdb redis.UniversalClient) *PATCache {
	if rdb == nil {
		return nil
	}
	return &PATCache{rdb: rdb}
}

func patCacheKey(hash string) string { return patCachePrefix + hash }

func patNonShadowKey(hash string) string { return patNonShadowPrefix + hash }

// Get returns the cached user_id for a token hash. A hit means the PAT was
// valid AND its owner was verified as a non-shadow user, so callers may skip
// the per-request user lookup. An entry without a matching non-shadow marker
// (written by a replica that predates the marker) is reported as a miss so
// the caller re-verifies and rewrites both keys. ok=false on cache miss or
// any Redis error — a dead Redis must not take down auth.
func (c *PATCache) Get(ctx context.Context, hash string) (userID string, ok bool) {
	if c == nil {
		return "", false
	}
	// Two pipelined GETs, not MGET/MULTI: the keys hash to different cluster
	// slots, and a UniversalClient may be a cluster client.
	pipe := c.rdb.Pipeline()
	entry := pipe.Get(ctx, patCacheKey(hash))
	marker := pipe.Get(ctx, patNonShadowKey(hash))
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		slog.Warn("pat_cache: get failed; falling back to DB", "error", err)
		return "", false
	}
	return patCacheHit(entry, marker)
}

// patCacheHit is a hit only when the entry exists and the non-shadow marker
// names the same user.
func patCacheHit(entry, marker *redis.StringCmd) (string, bool) {
	userID, err := entry.Result()
	if err != nil || userID == "" {
		return "", false
	}
	verified, err := marker.Result()
	if err != nil || verified != userID {
		return "", false
	}
	return userID, true
}

// Set populates the cache with the given TTL. Callers MUST call it only after
// verifying the owner is not a shadow user: it also writes the non-shadow
// marker that lets cache hits skip that check. Callers MUST pass a TTL no
// longer than the token's remaining lifetime — otherwise an entry could
// outlive the PAT's expires_at and let an expired token pass auth on
// cache hit. Use TTLForExpiry to compute it from a token's expires_at.
//
// Errors are logged and swallowed — a cache write failure is not a
// request failure.
func (c *PATCache) Set(ctx context.Context, hash, userID string, ttl time.Duration) {
	if c == nil || ttl <= 0 {
		return
	}
	_, err := c.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Set(ctx, patCacheKey(hash), userID, ttl)
		pipe.Set(ctx, patNonShadowKey(hash), userID, ttl)
		return nil
	})
	if err != nil {
		slog.Warn("pat_cache: set failed", "error", err)
	}
}

// TTLForExpiry returns the cache TTL for a token given its expires_at.
//   - Zero expiresAt (token never expires) → full AuthCacheTTL.
//   - expiresAt in the future → min(AuthCacheTTL, time until expiry).
//   - expiresAt at or before now → 0 (caller should skip caching; the
//     middleware shouldn't reach here because the SELECT already
//     filters expired tokens, but a TOCTOU between SELECT and Set is
//     possible).
//
// Pass time.Time{} when the token has no expiry (pgtype.Timestamptz with
// Valid=false maps to a zero Time).
func TTLForExpiry(now, expiresAt time.Time) time.Duration {
	if expiresAt.IsZero() {
		return AuthCacheTTL
	}
	remaining := expiresAt.Sub(now)
	if remaining <= 0 {
		return 0
	}
	if remaining < AuthCacheTTL {
		return remaining
	}
	return AuthCacheTTL
}

// Invalidate removes the entry for hash. Called on PAT revocation so the
// revoke takes effect immediately rather than waiting for the TTL.
func (c *PATCache) Invalidate(ctx context.Context, hash string) {
	if c == nil {
		return
	}
	// Separate DELs: the keys may live on different cluster slots.
	_, err := c.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Del(ctx, patCacheKey(hash))
		pipe.Del(ctx, patNonShadowKey(hash))
		return nil
	})
	if err != nil {
		slog.Warn("pat_cache: invalidate failed; entry will expire on TTL", "error", err)
	}
}
