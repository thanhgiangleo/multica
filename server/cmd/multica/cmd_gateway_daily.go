package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"

	"github.com/multica-ai/multica/server/internal/cli"
	"github.com/spf13/cobra"
)

var gatewayDailyCmd = &cobra.Command{Use: "gateway-daily", Short: "Manage owner-private daily Gateway delivery"}

type gatewayDailyResult struct {
	RequestID string `json:"request_id"`
	Cutoff    string `json:"cutoff"`
	Delivery  string `json:"report_delivery"`
	MessageID int64  `json:"message_id,omitempty"`
	Blocker   string `json:"blocker,omitempty"`
}

func init() {
	gatewayDailyCmd.AddCommand(&cobra.Command{Use: "deliver", Short: "Deliver verified daily summary from a FRIDAY issue task", Args: cobra.NoArgs, RunE: runGatewayDailyDeliver})
	gatewayDailyCmd.AddCommand(&cobra.Command{Use: "rule", Short: "Configure owner-only Telegram destination from JSON stdin", Args: cobra.NoArgs, RunE: runGatewayDailyRule})
	gatewayDailyCmd.AddCommand(&cobra.Command{Use: "rule-check", Short: "Read owner-only daily report routing metadata", Args: cobra.NoArgs, RunE: runGatewayDailyRuleCheck})
}

func gatewayDailyInput() (map[string]any, error) {
	data, err := io.ReadAll(io.LimitReader(os.Stdin, 16385))
	if err != nil || len(data) > 16384 {
		return nil, errors.New("invalid daily input")
	}
	var value map[string]any
	if json.Unmarshal(data, &value) != nil || value == nil {
		return nil, errors.New("invalid daily input")
	}
	return value, nil
}

func gatewayDailyClient(cmd *cobra.Command) (*cli.APIClient, string, error) {
	workspace, err := requireWorkspaceID(cmd)
	if err != nil || workspace == "" {
		return nil, "", errors.New("explicit workspace required")
	}
	client, err := newAPIClient(cmd)
	if err != nil {
		return nil, "", errors.New("daily delivery unavailable")
	}
	parsed, err := url.Parse(client.BaseURL)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, "", errors.New("HTTPS daily delivery required")
	}
	// Never forward a private summary through a redirect, including same-host
	// redirects that could rewrite the endpoint or authentication semantics.
	transport := *client.HTTPClient
	transport.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	client.HTTPClient = &transport
	return client, workspace, nil
}

func gatewayDailyResponseValid(result gatewayDailyResult, value map[string]any) bool {
	if result.RequestID != value["request_id"] || result.Cutoff != value["cutoff"] {
		return false
	}
	switch result.Delivery {
	case "sent":
		return result.MessageID > 0 && result.Blocker == ""
	case "blocked":
		return result.MessageID == 0 && result.Blocker == "BLOCKED_DELIVERY"
	case "unknown":
		return result.MessageID == 0 && result.Blocker == "BLOCKED_DELIVERY_UNKNOWN"
	default:
		return false
	}
}

func runGatewayDailyDeliver(cmd *cobra.Command, _ []string) error {
	value, err := gatewayDailyInput()
	if err != nil {
		return err
	}
	client, workspace, err := gatewayDailyClient(cmd)
	if err != nil {
		return err
	}
	ctx, cancel := cli.APIContext(context.Background())
	defer cancel()
	var result gatewayDailyResult
	path := fmt.Sprintf("/api/workspaces/%s/gateway-daily-reports/deliver", workspace)
	if client.PostJSON(ctx, path, value, &result) != nil || !gatewayDailyResponseValid(result, value) {
		return errors.New("daily delivery unavailable")
	}
	return cli.PrintJSON(os.Stdout, result)
}

type gatewayDailyRuleStatus struct {
	Enabled        *bool  `json:"enabled"`
	TargetVerified *bool  `json:"target_verified"`
	Scope          string `json:"scope"`
	InstallationID string `json:"installation_id,omitempty"`
	BotID          string `json:"bot_id,omitempty"`
	ChatID         string `json:"chat_id,omitempty"`
}

func runGatewayDailyRuleCheck(cmd *cobra.Command, _ []string) error {
	client, workspace, err := gatewayDailyClient(cmd)
	if err != nil {
		return err
	}
	ctx, cancel := cli.APIContext(context.Background())
	defer cancel()
	var result gatewayDailyRuleStatus
	path := fmt.Sprintf("/api/workspaces/%s/gateway-daily-reports/rule", workspace)
	if client.GetJSON(ctx, path, &result) != nil || result.Enabled == nil || result.TargetVerified == nil || result.Scope != "providers-only" {
		return errors.New("daily rule unavailable")
	}
	return cli.PrintJSON(os.Stdout, result)
}

func runGatewayDailyRule(cmd *cobra.Command, _ []string) error {
	value, err := gatewayDailyInput()
	if err != nil {
		return err
	}
	client, workspace, err := gatewayDailyClient(cmd)
	if err != nil {
		return err
	}
	ctx, cancel := cli.APIContext(context.Background())
	defer cancel()
	var result struct {
		Enabled *bool  `json:"enabled"`
		Scope   string `json:"scope"`
	}
	path := fmt.Sprintf("/api/workspaces/%s/gateway-daily-reports/rule", workspace)
	if client.PutJSON(ctx, path, value, &result) != nil || result.Enabled == nil || result.Scope != "providers-only" || *result.Enabled != value["enabled"] {
		return errors.New("daily rule unavailable")
	}
	return cli.PrintJSON(os.Stdout, result)
}
