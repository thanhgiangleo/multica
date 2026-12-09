package terminal

import (
	"testing"
	"time"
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
	if !s.acquire("k") || s.acquire("k") {
		t.Fatal("concurrency guard broken")
	}
	s.release("k")
	if !s.acquire("k") {
		t.Fatal("release failed")
	}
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
