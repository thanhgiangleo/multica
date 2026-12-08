/**
 * @vitest-environment jsdom
 */
import { act, renderHook, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { zbsApi } from "../api";
import { useCreateTelegramGuestInvite, useRevokeTelegramGuest, useRevokeTelegramGuestInvite } from "./mutations";
import { telegramGuestKeys } from "./queries";

function setup() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const invalidate = vi.spyOn(qc, "invalidateQueries");
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={qc}>{children}</QueryClientProvider>
  );
  return { qc, invalidate, wrapper };
}

describe("telegram guest mutations", () => {
  afterEach(() => vi.restoreAllMocks());

  it("creates an invite, refetches invites and never retains the code once unobserved", async () => {
    const issued = { invite: { id: "invite-1" }, code: "secret-code" };
    const create = vi.fn().mockResolvedValue(issued);
    vi.spyOn(zbsApi, "createTelegramGuestInvite").mockImplementation(create);
    const { qc, invalidate, wrapper } = setup();
    const { result, unmount } = renderHook(() => useCreateTelegramGuestInvite("ws-1", "inst-1"), { wrapper });

    let returned: unknown;
    await act(async () => { returned = await result.current.mutateAsync("Lan"); });
    expect(returned).toEqual(issued);
    expect(create).toHaveBeenCalledWith("ws-1", "inst-1", "Lan");
    expect(invalidate).toHaveBeenCalledWith({ queryKey: telegramGuestKeys.guestInvites("ws-1", "inst-1") });
    expect(JSON.stringify(qc.getQueryCache().getAll().map((q) => q.state.data))).not.toContain("secret-code");

    unmount();
    await waitFor(() => expect(qc.getMutationCache().getAll()).toHaveLength(0));
  });

  it("refetches invites even when creation fails", async () => {
    vi.spyOn(zbsApi, "createTelegramGuestInvite").mockImplementation(vi.fn().mockRejectedValue(new Error("boom")));
    const { invalidate, wrapper } = setup();
    const { result } = renderHook(() => useCreateTelegramGuestInvite("ws-1", "inst-1"), { wrapper });
    await act(async () => { await expect(result.current.mutateAsync("Lan")).rejects.toThrow("boom"); });
    expect(invalidate).toHaveBeenCalledWith({ queryKey: telegramGuestKeys.guestInvites("ws-1", "inst-1") });
  });

  it("revokes an invite and a guest, invalidating the matching list", async () => {
    const revokeInvite = vi.fn().mockResolvedValue(undefined);
    const revokeGuest = vi.fn().mockResolvedValue(undefined);
    vi.spyOn(zbsApi, "revokeTelegramGuestInvite").mockImplementation(revokeInvite);
    vi.spyOn(zbsApi, "revokeTelegramGuest").mockImplementation(revokeGuest);
    const { invalidate, wrapper } = setup();
    const invite = renderHook(() => useRevokeTelegramGuestInvite("ws-1", "inst-1"), { wrapper });
    const guest = renderHook(() => useRevokeTelegramGuest("ws-1", "inst-1"), { wrapper });

    await act(async () => { await invite.result.current.mutateAsync("invite-1"); });
    expect(revokeInvite).toHaveBeenCalledWith("ws-1", "inst-1", "invite-1");
    expect(invalidate).toHaveBeenLastCalledWith({ queryKey: telegramGuestKeys.guestInvites("ws-1", "inst-1") });

    await act(async () => { await guest.result.current.mutateAsync("shadow-1"); });
    expect(revokeGuest).toHaveBeenCalledWith("ws-1", "inst-1", "shadow-1");
    expect(invalidate).toHaveBeenLastCalledWith({ queryKey: telegramGuestKeys.guests("ws-1", "inst-1") });
  });
});
