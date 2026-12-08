package zalo

import (
	"strings"
	"testing"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
)

func TestZaloRecentContextPerGroupAndBounded(t *testing.T) {
	b := newRecentContextBuffer(2)
	b.Record("group-a", recentEntry{MessageID: "1", Sender: "Alice", Text: strings.Repeat("x", 1200)})
	b.Record("group-a", recentEntry{MessageID: "2", Sender: "Bob", Text: "two"})
	b.Record("group-b", recentEntry{MessageID: "other", Sender: "Eve", Text: "secret"})
	b.Record("group-a", recentEntry{MessageID: "3", Sender: "Carol", Text: "three"})
	b.Record("group-a", recentEntry{MessageID: "3", Sender: "Carol", Text: "duplicate"})
	got := b.Snapshot("group-a", "3")
	if len(got) != 1 || got[0].Text != "two" || strings.Contains(renderRecentContextBlock(got), "secret") {
		t.Fatalf("wrong recent context: %+v", got)
	}
	if gotOther := b.Snapshot("group-b", ""); len(gotOther) != 1 || gotOther[0].Text != "secret" {
		t.Fatalf("cross-group leak: %+v", gotOther)
	}
}

func TestZaloRecentContextDoesNotRewriteCommandsOrPrivateMessages(t *testing.T) {
	b := newRecentContextBuffer(10)
	b.Record("group", recentEntry{MessageID: "old", Sender: "Alice", Text: "previous"})
	msg := channel.InboundMessage{Source: channel.Source{ChatID: "group", ChatType: channel.ChatTypeGroup}, AddressedToBot: true, Text: "question", CommandText: "question"}
	got := enrichWithRecentContext(msg, "trigger", b)
	if !strings.Contains(got.Text, "[Alice]: previous") || !strings.HasSuffix(got.Text, "question") || got.CommandText != "question" {
		t.Fatalf("wrong enrichment: %+v", got)
	}
	msg.CommandText, msg.Text = "/issue create", "/issue create"
	if got := enrichWithRecentContext(msg, "trigger", b); got.Text != msg.Text {
		t.Fatalf("command modified: %+v", got)
	}
	msg.Source.ChatType = channel.ChatTypeP2P
	msg.Text, msg.CommandText = "question", "question"
	if got := enrichWithRecentContext(msg, "trigger", b); got.Text != msg.Text {
		t.Fatalf("private message modified: %+v", got)
	}
}

func TestZaloRecentContextDoesNotIncludePhotoURL(t *testing.T) {
	u := Update{EventName: "message.image.received", Message: Message{MessageID: "image", From: Sender{DisplayName: "Alice"}, PhotoURL: "https://example.invalid/signed?secret=hidden", Caption: "look"}}
	e, ok := recentEntryFromUpdate(u)
	if !ok || e.Text != "[Image]\nlook" || strings.Contains(e.Text, "hidden") {
		t.Fatalf("photo URL in context: %+v", e)
	}
}
