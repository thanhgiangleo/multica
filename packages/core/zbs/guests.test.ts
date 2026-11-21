// @vitest-environment node
import { describe, expect, it } from "vitest";
import type { AgentInvocationTarget } from "../types";
import { agentAllowsGuests } from "./guests";

function ws(): AgentInvocationTarget {
  return { target_type: "workspace", target_id: null };
}
function member(id: string): AgentInvocationTarget {
  return { target_type: "member", target_id: id };
}
function team(id: string): AgentInvocationTarget {
  return { target_type: "team", target_id: id };
}

describe("agentAllowsGuests", () => {
  // Mirrors server GuestMayInvokeAgent: public_to AND a workspace target.
  it.each([
    { name: "public_to + workspace", mode: "public_to", targets: [ws()], allowed: true },
    { name: "public_to + workspace + member", mode: "public_to", targets: [member("u"), ws()], allowed: true },
    { name: "public_to + member only", mode: "public_to", targets: [member("u")], allowed: false },
    { name: "public_to + team only", mode: "public_to", targets: [team("t")], allowed: false },
    { name: "public_to + no targets", mode: "public_to", targets: [], allowed: false },
    { name: "public_to + absent targets", mode: "public_to", targets: undefined, allowed: false },
    { name: "private + stale workspace target", mode: "private", targets: [ws()], allowed: false },
    { name: "absent mode", mode: undefined, targets: [ws()], allowed: false },
    { name: "unknown mode", mode: "everyone", targets: [ws()], allowed: false },
  ] as const)("$name -> $allowed", ({ mode, targets, allowed }) => {
    expect(
      agentAllowsGuests({
        permission_mode: mode as never,
        invocation_targets: targets as readonly AgentInvocationTarget[] | undefined,
      }),
    ).toBe(allowed);
  });

  it("fails safe for a missing agent", () => {
    expect(agentAllowsGuests(null)).toBe(false);
    expect(agentAllowsGuests(undefined)).toBe(false);
  });
});
