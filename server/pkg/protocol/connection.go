package protocol

// Connection recovery is intentionally restricted to the three built-in runtimes.
func SupportsConnectionCheck(provider string) bool {
	return provider == "hermes" || provider == "claude" || provider == "codex"
}

func CanRecoverConnection(provider, status string) bool {
	return SupportsConnectionCheck(provider) && (status == "offline" || status == "error")
}

type ConnectionStep struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Code   string `json:"code,omitempty"`
}

type ConnectionCommand struct {
	ID          string `json:"id"`
	AgentID     string `json:"agent_id"`
	RuntimeID   string `json:"runtime_id"`
	WorkspaceID string `json:"workspace_id"`
	Provider    string `json:"provider"`
	Action      string `json:"action"`
}

type ConnectionResult struct {
	Status string           `json:"status"`
	Steps  []ConnectionStep `json:"steps"`
	Code   string           `json:"code,omitempty"`
}
