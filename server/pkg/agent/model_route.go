package agent

import (
	"encoding/json"
	"strings"
)

// Where a ModelRoute came from.
const (
	// ModelRouteSourceReported: the agent said which model answered.
	ModelRouteSourceReported = "reported"
	// ModelRouteSourceConfigured: only the agent's configuration is known, so
	// the model may differ from the one that really answers.
	ModelRouteSourceConfigured = "configured"
)

// ModelRoute is which model is answering a run right now and how much it was
// asked to think. Model is the deployment that served the last response;
// Requested is the model the run was configured to call. Fallback is true when
// the answer did not come from the requested route, either because a routing
// proxy fell over to another deployment ("litellm") or because the agent
// switched to its own fallback provider ("hermes").
type ModelRoute struct {
	Model              string `json:"model"`
	Requested          string `json:"requested,omitempty"`
	ResponseModel      string `json:"response_model,omitempty"`
	Evidence           string `json:"evidence,omitempty"`
	Thinking           string `json:"thinking,omitempty"`
	Fallback           bool   `json:"fallback"`
	FallbackSource     string `json:"fallback_source,omitempty"`
	AttemptedFallbacks int    `json:"attempted_fallbacks,omitempty"`
	Source             string `json:"source"`
}

// parseACPModelRouteFromMeta reads the route Hermes publishes on
// `_meta.hermes.route` of a usage_update. It reports false when the object is
// absent or names no model, so a client that never sends one is not mistaken
// for one that reported an empty route.
func parseACPModelRouteFromMeta(meta json.RawMessage) (ModelRoute, bool) {
	if len(meta) == 0 || string(meta) == "null" {
		return ModelRoute{}, false
	}
	var envelope struct {
		Hermes struct {
			Route *struct {
				Model              string `json:"model"`
				Source             string `json:"source"`
				Requested          string `json:"requested"`
				ResponseModel      string `json:"responseModel"`
				Evidence           string `json:"evidence"`
				Thinking           string `json:"thinking"`
				Fallback           bool   `json:"fallback"`
				FallbackSource     string `json:"fallbackSource"`
				AttemptedFallbacks int    `json:"attemptedFallbacks"`
			} `json:"route"`
		} `json:"hermes"`
	}
	if err := json.Unmarshal(meta, &envelope); err != nil || envelope.Hermes.Route == nil {
		return ModelRoute{}, false
	}
	r := envelope.Hermes.Route
	model := strings.TrimSpace(r.Model)
	if model == "" {
		return ModelRoute{}, false
	}
	source := ModelRouteSourceReported
	if r.Source == ModelRouteSourceConfigured {
		source = ModelRouteSourceConfigured
	}
	return ModelRoute{
		Model:              model,
		Requested:          strings.TrimSpace(r.Requested),
		ResponseModel:      strings.TrimSpace(r.ResponseModel),
		Evidence:           strings.TrimSpace(r.Evidence),
		Thinking:           strings.TrimSpace(r.Thinking),
		Fallback:           r.Fallback,
		FallbackSource:     strings.TrimSpace(r.FallbackSource),
		AttemptedFallbacks: max(r.AttemptedFallbacks, 0),
		Source:             source,
	}, true
}
