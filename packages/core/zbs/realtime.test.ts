// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import { QueryClient } from "@tanstack/react-query";
import { zbsRealtimeHandlers } from "./realtime";
import { zaloKeys } from "./zalo/queries";

describe("zbsRealtimeHandlers", () => {
  it("refreshes Zalo installations for the current workspace", () => {
    const qc = new QueryClient();
    const spy = vi.spyOn(qc, "invalidateQueries");
    zbsRealtimeHandlers(qc, () => "ws1").zalo_installation!();
    expect(spy).toHaveBeenCalledWith({ queryKey: zaloKeys.installations("ws1") });
  });

  it("does nothing without a workspace", () => {
    const qc = new QueryClient();
    const spy = vi.spyOn(qc, "invalidateQueries");
    zbsRealtimeHandlers(qc, () => null).zalo_installation!();
    expect(spy).not.toHaveBeenCalled();
  });
});
