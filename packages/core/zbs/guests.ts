import { effectiveAccessScope } from "../agents/effective-access";
import type { AgentInvocationTarget, AgentPermissionMode } from "../types";

/**
 * Whether channel guests (Telegram/Zalo shadow users) may invoke this agent.
 * Guests follow the ordinary member invocation policy, so this mirrors the
 * server's `GuestMayInvokeAgent` (`server/internal/service/agent_invocation.go`):
 * only a `public_to` agent with a workspace-wide invocation target. Fails safe
 * to false when the permission fields are absent.
 */
export function agentAllowsGuests(
  agent: {
    permission_mode?: AgentPermissionMode | null;
    invocation_targets?: readonly AgentInvocationTarget[] | null;
  } | null | undefined,
): boolean {
  return effectiveAccessScope(agent?.permission_mode, agent?.invocation_targets) === "workspace";
}
