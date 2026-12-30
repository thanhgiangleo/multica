package terminal

import (
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestTicketSingleUseAndBinding(t *testing.T) {
	s := NewService(Config{}, nil)
	id, err := s.IssueTicket("u1", "w1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := s.redeem(id, "w2"); ok {
		t.Fatal("ticket accepted for another workspace")
	}
	if _, ok := s.redeem(id, "w1"); ok {
		t.Fatal("ticket reusable after a rejected redeem")
	}
	id, _ = s.IssueTicket("u1", "w1")
	tk, ok := s.redeem(id, "w1")
	if !ok || tk.userID != "u1" {
		t.Fatal("valid ticket rejected")
	}
	if _, ok := s.redeem(id, "w1"); ok {
		t.Fatal("ticket reused")
	}
}

func TestTicketExpiry(t *testing.T) {
	s := NewService(Config{}, nil)
	id, _ := s.IssueTicket("u1", "w1")
	s.now = func() time.Time { return time.Now().Add(ticketTTL + time.Second) }
	if _, ok := s.redeem(id, "w1"); ok {
		t.Fatal("expired ticket accepted")
	}
}

func TestOneSessionPerUser(t *testing.T) {
	s := NewService(Config{}, nil)
	release, ok := s.acquire("k")
	if _, again := s.acquire("k"); !ok || again {
		t.Fatal("concurrency guard broken")
	}
	release()
	if _, ok := s.acquire("k"); !ok {
		t.Fatal("release failed")
	}
}

// Two API instances share nothing but Redis.
func TestTicketsAndSessionsAcrossInstances(t *testing.T) {
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" {
		t.Skip("REDIS_TEST_URL not set")
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { rdb.Close() })
	a, b := NewService(Config{}, nil), NewService(Config{}, nil)
	a.Share(rdb)
	b.Share(rdb)
	id, err := a.IssueTicket("u1", "w-shared")
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := b.redeem(id, "w-shared"); !ok || got.userID != "u1" {
		t.Fatal("ticket from the other instance rejected")
	}
	if _, ok := a.redeem(id, "w-shared"); ok {
		t.Fatal("ticket reused")
	}
	release, ok := a.acquire("w-shared|u1")
	if _, again := b.acquire("w-shared|u1"); !ok || again {
		t.Fatal("second session allowed on the other instance")
	}
	release()
	free, ok := b.acquire("w-shared|u1")
	if !ok {
		t.Fatal("release not seen by the other instance")
	}
	free()
}

func TestEnabledRequiresAllFields(t *testing.T) {
	if (Config{Addr: "a:22", User: "u", KeyFile: "k"}).Enabled() {
		t.Fatal("enabled without known_hosts")
	}
}

func TestLimits(t *testing.T) {
	if (Config{}).maxSession() != defaultMaxSession || (Config{}).idleTimeout() != defaultIdleTimeout {
		t.Fatal("defaults")
	}
	if (Config{MaxSession: -1, IdleTimeout: -1}).maxSession() != 0 {
		t.Fatal("negative must disable")
	}
	if (Config{MaxSession: 24 * time.Hour}).maxSession() != 24*time.Hour {
		t.Fatal("override")
	}
}
