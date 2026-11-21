package zalo

import (
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
)

// This file mirrors telegram/recent_context.go. Zalo's getUpdates is
// consume-once and the Bot API exposes no chat history, so each installation's
// polling loop keeps a bounded in-memory ring of group messages it has already
// received. When a member mentions the bot, the preceding window is inlined as
// a <recent_context> block ahead of the instruction.
//
// Retention contract: an unaddressed group message never creates a session or
// turn on its own. It lives only in this per-loop ring, and is persisted only
// when a later addressed turn includes it in its rewritten text. A restart or
// installation swap starts with an empty ring. The ring only sees what Zalo
// delivers to the bot.

// DefaultRecentContextSize is the number of preceding group messages kept per
// chat and inlined on a mention. Matches Telegram and Lark.
const DefaultRecentContextSize = 10

const (
	maxRecentContextChats     = 256
	maxRecentContextTextRunes = 1000
	maxRecentSenderRunes      = 80
)

type recentEntry struct {
	MessageID string
	Sender    string
	Text      string
}

// recentContextBuffer keeps the last N human group messages per chat. A nil
// buffer disables the feature; every method is nil-safe.
type recentContextBuffer struct {
	size  int
	mu    sync.Mutex
	rings map[string]*recentRing
	clock uint64
}

type recentRing struct {
	entries []recentEntry
	touched uint64
}

func newRecentContextBuffer(size int) *recentContextBuffer {
	if size <= 0 {
		return nil
	}
	return &recentContextBuffer{size: size, rings: map[string]*recentRing{}}
}

// Record appends one message to its chat ring. A replayed message id is not
// recorded twice.
func (b *recentContextBuffer) Record(chatID string, e recentEntry) {
	if b == nil || chatID == "" || e.MessageID == "" {
		return
	}
	e.Text = truncateRunes(e.Text, maxRecentContextTextRunes)
	e.Sender = truncateRunes(e.Sender, maxRecentSenderRunes)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.clock++
	ring, ok := b.rings[chatID]
	if !ok {
		if len(b.rings) >= maxRecentContextChats {
			b.evictOldestLocked()
		}
		ring = &recentRing{}
		b.rings[chatID] = ring
	}
	ring.touched = b.clock
	for _, existing := range ring.entries {
		if existing.MessageID == e.MessageID {
			return
		}
	}
	ring.entries = append(ring.entries, e)
	if extra := len(ring.entries) - b.size; extra > 0 {
		ring.entries = append([]recentEntry(nil), ring.entries[extra:]...)
	}
}

// Snapshot returns a copy of one chat's entries oldest-first, minus exclude.
func (b *recentContextBuffer) Snapshot(chatID string, exclude string) []recentEntry {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	ring, ok := b.rings[chatID]
	if !ok {
		return nil
	}
	out := make([]recentEntry, 0, len(ring.entries))
	for _, e := range ring.entries {
		if e.MessageID != exclude {
			out = append(out, e)
		}
	}
	return out
}

func (b *recentContextBuffer) evictOldestLocked() {
	var oldestKey string
	var oldest uint64
	found := false
	for k, r := range b.rings {
		if !found || r.touched < oldest {
			oldestKey, oldest, found = k, r.touched, true
		}
	}
	if found {
		delete(b.rings, oldestKey)
	}
}

// recentEntryFromUpdate renders one received group message the way members saw
// it: the raw text or caption, with an image placeholder. It never includes the
// provider photo URL.
func recentEntryFromUpdate(u Update) (recentEntry, bool) {
	m := u.Message
	if m.MessageID == "" || m.From.IsBot {
		return recentEntry{}, false
	}
	var text string
	switch u.EventName {
	case "message.text.received":
		text = strings.TrimSpace(m.Text)
	case "message.image.received":
		text = "[Image]"
		if caption := strings.TrimSpace(m.Caption); caption != "" {
			text += "\n" + caption
		}
	default:
		return recentEntry{}, false
	}
	if text == "" {
		return recentEntry{}, false
	}
	text = redactBareGuestCodes(text)
	sender := strings.TrimSpace(m.From.DisplayName)
	if sender == "" {
		sender = "Unknown user"
	}
	return recentEntry{MessageID: string(m.MessageID), Sender: sender, Text: text}, true
}

// enrichWithRecentContext prefixes the agent-facing Text only. CommandText is
// left untouched so slash commands are still parsed from the member's line.
func enrichWithRecentContext(msg channel.InboundMessage, providerMessageID string, recent *recentContextBuffer) channel.InboundMessage {
	if recent == nil || msg.Source.ChatType != channel.ChatTypeGroup || !msg.AddressedToBot ||
		strings.HasPrefix(strings.TrimSpace(msg.CommandText), "/") {
		return msg
	}
	entries := recent.Snapshot(msg.Source.ChatID, providerMessageID)
	if len(entries) == 0 {
		return msg
	}
	block := renderRecentContextBlock(entries)
	if msg.Text == "" {
		msg.Text = block
	} else {
		msg.Text = block + "\n\n" + msg.Text
	}
	return msg
}

func renderRecentContextBlock(entries []recentEntry) string {
	lines := make([]string, 0, len(entries))
	for _, e := range entries {
		lines = append(lines, fmt.Sprintf("[%s]: %s", e.Sender, e.Text))
	}
	return fmt.Sprintf("<recent_context count=\"%d\">\n%s\n</recent_context>", len(entries), strings.Join(lines, "\n"))
}

func truncateRunes(s string, max int) string {
	if max <= 0 || utf8.RuneCountInString(s) <= max {
		return s
	}
	r := []rune(s)
	return string(r[:max]) + "…"
}
