package zalo

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
)

type zaloRawEvent struct {
	BotID     string `json:"bot_id"`
	EventType string `json:"event_type"`
	// Generation pins the event to the installation config the polling loop
	// was built from, so an old loop cannot ingest into a swapped install.
	Generation string `json:"generation,omitempty"`
	PhotoURL   string `json:"photo_url,omitempty"`
}

// installGeneration identifies one active bot routing epoch. Credential
// rotation of the same active bot preserves the epoch so accepted updates
// remain deliverable; revoke/reinstall and bot swaps create a fresh epoch.
func installGeneration(config []byte) string {
	var cfg installConfig
	if json.Unmarshal(config, &cfg) == nil && cfg.Generation != "" {
		return cfg.Generation
	}
	// Configs without an explicit epoch still exist in test fixtures and may
	// have been stored before this field was introduced.
	return installCredentialGeneration(config)
}

// installCredentialGeneration fences sends made with superseded credentials.
func installCredentialGeneration(config []byte) string {
	sum := sha256.Sum256(config)
	return hex.EncodeToString(sum[:16])
}

// stripVerifiedMention removes only exact @display-name mentions bounded by whitespace.
func stripVerifiedMention(text, botName string) (string, bool) {
	text = strings.TrimSpace(text)
	name := strings.TrimSpace(botName)
	if name == "" {
		return text, false
	}
	needle := "@" + name
	var out strings.Builder
	addressed := false
	for len(text) > 0 {
		i := strings.Index(text, needle)
		if i < 0 {
			out.WriteString(text)
			break
		}
		end := i + len(needle)
		leftOK := i == 0
		if !leftOK {
			r, _ := utf8.DecodeLastRuneInString(text[:i])
			leftOK = unicode.IsSpace(r)
		}
		rightOK := end == len(text)
		if !rightOK {
			r, _ := utf8.DecodeRuneInString(text[end:])
			rightOK = unicode.IsSpace(r)
		}
		if !leftOK || !rightOK {
			out.WriteString(text[:end])
			text = text[end:]
			continue
		}
		addressed = true
		out.WriteString(strings.TrimRightFunc(text[:i], unicode.IsSpace))
		text = strings.TrimLeftFunc(text[end:], unicode.IsSpace)
		if out.Len() > 0 && text != "" {
			out.WriteByte(' ')
		}
	}
	return strings.TrimSpace(out.String()), addressed
}
func inboundFromUpdate(u Update, botID, botName string) (channel.InboundMessage, bool) {
	return inboundFromUpdateGen(u, botID, botName, "")
}

func inboundFromUpdateGen(u Update, botID, botName, generation string) (channel.InboundMessage, bool) {
	m := u.Message
	if u.EventName != "message.text.received" && u.EventName != "message.image.received" {
		return channel.InboundMessage{}, false
	}
	if m.MessageID == "" || m.From.ID == "" || m.From.IsBot || string(m.From.ID) == botID || m.Chat.ID == "" {
		return channel.InboundMessage{}, false
	}
	// Fail closed: an unknown or missing chat type must never be treated as a
	// private chat, because private chats bypass the group mention gate.
	var group bool
	var chatType channel.ChatType
	switch strings.ToUpper(strings.TrimSpace(m.Chat.ChatType)) {
	case "PRIVATE":
		chatType = channel.ChatTypeP2P
	case "GROUP":
		group = true
		chatType = channel.ChatTypeGroup
	default:
		return channel.InboundMessage{}, false
	}
	text := strings.TrimSpace(m.Text)
	kind := channel.MsgTypeText
	if u.EventName == "message.image.received" {
		kind = channel.MsgTypeImage
		text = strings.TrimSpace(m.Caption)
	}
	if kind == channel.MsgTypeText && text == "" {
		return channel.InboundMessage{}, false
	}
	// A bare invitation code is not a pairing attempt, but it is still a
	// secret: redact it before it becomes the command, transcript or context.
	text = redactBareGuestCodes(text)
	addressed := !group
	if group {
		text, addressed = stripVerifiedMention(text, botName)
	}
	commandText := text
	photoURL := ""
	if kind == channel.MsgTypeImage {
		// Bot API photo is a URL string; photo_url is supported for older payloads.
		_ = json.Unmarshal(m.Photo, &photoURL)
		if photoURL == "" {
			photoURL = m.PhotoURL
		}
		if photoURL != "" {
			text = "[Image]"
			if commandText != "" && !strings.HasPrefix(commandText, "/") {
				text += "\n" + commandText
			}
		}
	}
	raw, _ := json.Marshal(zaloRawEvent{BotID: botID, EventType: u.EventName, Generation: generation, PhotoURL: photoURL})
	chatID := string(m.Chat.ID)
	msgID := string(m.MessageID)
	return channel.InboundMessage{
		EventID: u.EventName + ":" + chatID + ":" + msgID, MessageID: chatID + ":" + msgID,
		Source: channel.Source{ChannelType: TypeZalo, ChatID: chatID, ChatType: chatType, SenderID: string(m.From.ID), SenderStableID: string(m.From.ID), SenderName: m.From.DisplayName},
		Type:   kind, Text: text, CommandText: commandText, AddressedToBot: addressed, Raw: raw,
	}, true
}
