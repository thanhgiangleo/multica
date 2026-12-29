package daemon

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"time"

	"github.com/multica-ai/multica/server/pkg/protocol"
)

const (
	// connectionClaimInterval paces polling for queued connection requests.
	// Short enough to feel responsive from the UI, long enough to be cheap
	// for a daemon that never receives one.
	connectionClaimInterval = 5 * time.Second
	// connectionProbeTimeout bounds each network step so one wedged lookup
	// cannot stall the claim loop.
	connectionProbeTimeout = 10 * time.Second
)

// ClaimConnectionCommands asks the server for pending connection requests
// queued for one local runtime.
func (c *Client) ClaimConnectionCommands(ctx context.Context, runtimeID string) ([]protocol.ConnectionCommand, error) {
	var cmds []protocol.ConnectionCommand
	err := c.postJSON(ctx, fmt.Sprintf("/api/daemon/runtimes/%s/connection/claim", runtimeID), map[string]any{}, &cmds)
	if err != nil {
		return nil, err
	}
	return cmds, nil
}

// ReportConnection posts the daemon's diagnosis for one claimed request.
func (c *Client) ReportConnection(ctx context.Context, runtimeID, requestID string, result protocol.ConnectionResult) error {
	return c.postJSON(ctx, fmt.Sprintf("/api/daemon/runtimes/%s/connection/%s/result", runtimeID, requestID), result, nil)
}

func (d *Daemon) connectionRecoveryLoop(ctx context.Context) {
	ticker := time.NewTicker(connectionClaimInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.claimConnectionCommands(ctx)
		}
	}
}

// claimConnectionCommands polls every local built-in runtime the daemon owns.
// A claim round is best-effort: a transient error here is retried on the next
// tick and never surfaced as a task failure.
func (d *Daemon) claimConnectionCommands(ctx context.Context) {
	for _, rid := range d.allRuntimeIDs() {
		rt := d.lookupRuntime(rid)
		if rt == nil || !protocol.SupportsConnectionCheck(rt.Provider) || rt.ProfileID != "" {
			continue
		}
		cmds, err := d.client.ClaimConnectionCommands(ctx, rid)
		if err != nil {
			d.logger.Debug("connection claim failed", "runtime", rid, "error", err)
			continue
		}
		for _, cmd := range cmds {
			d.runConnectionCommand(ctx, cmd)
		}
	}
}

func (d *Daemon) lookupRuntime(rid string) *Runtime {
	d.mu.Lock()
	defer d.mu.Unlock()
	rt, ok := d.runtimeIndex[rid]
	if !ok {
		return nil
	}
	return &rt
}

func (d *Daemon) runConnectionCommand(ctx context.Context, cmd protocol.ConnectionCommand) {
	steps := d.diagnoseConnection(ctx, cmd.Provider)
	result := protocol.ConnectionResult{Steps: steps}
	passed := connectionStepsPassed(steps)
	switch cmd.Action {
	case "check":
		if passed {
			result.Status = "completed"
		} else {
			result.Status = "failed"
			result.Code = connectionFailureCode(steps)
		}
	case "recover":
		if !passed {
			result.Status = "failed"
			result.Code = connectionFailureCode(steps)
			break
		}
		d.kickRuntimeReconnect(cmd.Provider)
		// Re-registration runs on the agent-discovery loop; only a fresh
		// heartbeat confirms the runtime is back, so report "verifying" and
		// let the server settle the outcome.
		result.Status = "verifying"
	}
	if err := d.client.ReportConnection(ctx, cmd.RuntimeID, cmd.ID, result); err != nil {
		d.logger.Warn("connection recovery: failed to report result", "request", cmd.ID, "error", err)
	}
}

// diagnoseConnection reports DNS, server reachability and CLI availability.
// It stops after the first failed step: the later steps would be noise when
// the host cannot resolve its own server name.
func (d *Daemon) diagnoseConnection(ctx context.Context, provider string) []protocol.ConnectionStep {
	host, isIP := d.serverHost()
	if isIP {
		return d.diagnoseConnectionFrom(ctx, provider, host, "passed", "")
	}
	pctx, cancel := context.WithTimeout(ctx, connectionProbeTimeout)
	_, err := net.DefaultResolver.LookupHost(pctx, host)
	cancel()
	if err != nil {
		return d.diagnoseConnectionFrom(ctx, provider, host, "failed", "dns_failed")
	}
	return d.diagnoseConnectionFrom(ctx, provider, host, "passed", "")
}

func (d *Daemon) diagnoseConnectionFrom(ctx context.Context, provider, host string, dnsStatus, dnsCode string) []protocol.ConnectionStep {
	steps := []protocol.ConnectionStep{{Name: "dns", Status: dnsStatus, Code: dnsCode}}
	if dnsStatus != "passed" {
		return appendSkipped(steps, "multica", "cli")
	}

	// Any HTTP answer proves the network path; only the code is judged.
	pctx, cancel := context.WithTimeout(ctx, connectionProbeTimeout)
	req, err := http.NewRequestWithContext(pctx, http.MethodGet, d.client.baseURL+"/health", nil)
	if err == nil && d.client.token != "" {
		req.Header.Set("Authorization", "Bearer "+d.client.token)
	}
	resp, doErr := (&http.Client{Timeout: connectionProbeTimeout, Transport: newAPITransport()}).Do(req)
	cancel()
	if doErr != nil {
		var certErr *tls.CertificateVerificationError
		if errors.As(doErr, &certErr) {
			return appendSkipped(append(steps, protocol.ConnectionStep{Name: "multica", Status: "failed", Code: "tls_failed"}), "cli")
		}
		return appendSkipped(append(steps, protocol.ConnectionStep{Name: "multica", Status: "failed", Code: "connect_failed"}), "cli")
	}
	code := "passed"
	status := "passed"
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		code, status = "auth_failed", "failed"
	} else if resp.StatusCode >= http.StatusInternalServerError {
		code, status = "server_failed", "failed"
	}
	resp.Body.Close()
	steps = append(steps, protocol.ConnectionStep{Name: "multica", Status: status, Code: code})
	if status != "passed" {
		return appendSkipped(steps, "cli")
	}

	entry, known := d.cfg.Agents[provider]
	if !known {
		return append(steps, protocol.ConnectionStep{Name: "cli", Status: "skipped", Code: "cli_unavailable"})
	}
	candidate := entry.Path
	if candidate == "" {
		if candidate, err = exec.LookPath(entry.Command); err != nil {
			return append(steps, protocol.ConnectionStep{Name: "cli", Status: "failed", Code: "cli_unavailable"})
		}
	}
	st, statErr := os.Stat(candidate)
	if statErr != nil || !st.Mode().IsRegular() {
		return append(steps, protocol.ConnectionStep{Name: "cli", Status: "failed", Code: "cli_unavailable"})
	}
	return append(steps, protocol.ConnectionStep{Name: "cli", Status: "passed"})
}

// serverHost splits the configured server URL into a lookup host and a flag
// for IP-literal hosts, which need no DNS resolution.
func (d *Daemon) serverHost() (string, bool) {
	u, err := url.Parse(d.client.baseURL)
	if err != nil || u.Host == "" {
		return "", true
	}
	host := u.Hostname()
	if net.ParseIP(host) != nil {
		return host, true
	}
	return host, false
}

func appendSkipped(steps []protocol.ConnectionStep, names ...string) []protocol.ConnectionStep {
	for _, n := range names {
		steps = append(steps, protocol.ConnectionStep{Name: n, Status: "skipped"})
	}
	return steps
}

func connectionStepsPassed(steps []protocol.ConnectionStep) bool {
	for _, s := range steps {
		if s.Status == "failed" {
			return false
		}
	}
	return true
}

func connectionFailureCode(steps []protocol.ConnectionStep) string {
	for _, s := range steps {
		if s.Status == "failed" && s.Code != "" {
			return s.Code
		}
	}
	return "connect_failed"
}

// kickRuntimeReconnect drops the cached CLI verdict and asks the discovery
// loop to re-probe and re-register the provider. The kick is non-blocking:
// the channel already holds a pending round, and that round covers this one.
func (d *Daemon) kickRuntimeReconnect(provider string) {
	d.mu.Lock()
	delete(d.agentVersions, provider)
	d.mu.Unlock()
	select {
	case d.agentDiscoveryKick <- struct{}{}:
	default:
	}
}
