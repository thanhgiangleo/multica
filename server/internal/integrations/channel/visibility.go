package channel

// OwnerVisibleChatSource reports whether the agent owner may inspect a
// channel-originated chat without becoming its creator or a participant.
// Keep this allowlist aligned with the owner-visible session list query.
func OwnerVisibleChatSource(source string) bool {
	switch source {
	case "telegram", "zalo":
		return true
	default:
		return false
	}
}
