/**
 * @vitest-environment jsdom
 */
import { act, renderHook, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { zbsApi } from "../api";
import { useCreateZaloGuestInvite, useRevokeZaloGuest, useRevokeZaloGuestInvite, useSetZaloShareLink } from "./mutations";
import { zaloKeys } from "./queries";

function setup() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const invalidate = vi.spyOn(qc, "invalidateQueries");
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={qc}>{children}</QueryClientProvider>
  );
  return { qc, invalidate, wrapper };
}

describe("zalo guest mutations", () => {
  afterEach(() => vi.restoreAllMocks());

  it("creates an invite, refetches invites and never retains the code once unobserved", async () => {
    const issued = { invite: { id: "invite-1" }, code: "secret-code" };
    const create = vi.fn().mockResolvedValue(issued);
    vi.spyOn(zbsApi, "createZaloGuestInvite").mockImplementation(create);
    const { qc, invalidate, wrapper } = setup();
    const { result, unmount } = renderHook(() => useCreateZaloGuestInvite("ws-1", "inst-1"), { wrapper });

    let returned: unknown;
    await act(async () => { returned = await result.current.mutateAsync("Lan"); });
    expect(returned).toEqual(issued);
    expect(create).toHaveBeenCalledWith("ws-1", "inst-1", "Lan");
    expect(invalidate).toHaveBeenCalledWith({ queryKey: zaloKeys.guestInvites("ws-1", "inst-1") });
    expect(JSON.stringify(qc.getQueryCache().getAll().map((q) => q.state.data))).not.toContain("secret-code");

    unmount();
    await waitFor(() => expect(qc.getMutationCache().getAll()).toHaveLength(0));
  });

  it("refetches invites even when creation fails", async () => {
    vi.spyOn(zbsApi, "createZaloGuestInvite").mockImplementation(vi.fn().mockRejectedValue(new Error("boom")));
    const { invalidate, wrapper } = setup();
    const { result } = renderHook(() => useCreateZaloGuestInvite("ws-1", "inst-1"), { wrapper });
    await act(async () => { await expect(result.current.mutateAsync("Lan")).rejects.toThrow("boom"); });
    expect(invalidate).toHaveBeenCalledWith({ queryKey: zaloKeys.guestInvites("ws-1", "inst-1") });
  });

  it("revokes an invite and a guest, invalidating the matching list", async () => {
    const revokeInvite = vi.fn().mockResolvedValue(undefined);
    const revokeGuest = vi.fn().mockResolvedValue(undefined);
    vi.spyOn(zbsApi, "revokeZaloGuestInvite").mockImplementation(revokeInvite);
    vi.spyOn(zbsApi, "revokeZaloGuest").mockImplementation(revokeGuest);
    const { invalidate, wrapper } = setup();
    const invite = renderHook(() => useRevokeZaloGuestInvite("ws-1", "inst-1"), { wrapper });
    const guest = renderHook(() => useRevokeZaloGuest("ws-1", "inst-1"), { wrapper });

    await act(async () => { await invite.result.current.mutateAsync("invite-1"); });
    expect(revokeInvite).toHaveBeenCalledWith("ws-1", "inst-1", "invite-1");
    expect(invalidate).toHaveBeenLastCalledWith({ queryKey: zaloKeys.guestInvites("ws-1", "inst-1") });

    await act(async () => { await guest.result.current.mutateAsync("shadow-1"); });
    expect(revokeGuest).toHaveBeenCalledWith("ws-1", "inst-1", "shadow-1");
    expect(invalidate).toHaveBeenLastCalledWith({ queryKey: zaloKeys.guests("ws-1", "inst-1") });
  });
});

describe("zalo share link mutation", () => {
  afterEach(() => vi.restoreAllMocks());

  it("saves the link, then refetches the installations that carry it", async () => {
    const save = vi.fn().mockResolvedValue({ id: "inst-1", share_link: "https://zalo.me/123" });
    vi.spyOn(zbsApi, "setZaloShareLink").mockImplementation(save);
    const { invalidate, wrapper } = setup();
    const { result } = renderHook(() => useSetZaloShareLink("ws-1", "inst-1"), { wrapper });
    await act(async () => { await result.current.mutateAsync("https://zalo.me/123"); });
    expect(save).toHaveBeenCalledWith("ws-1", "inst-1", "https://zalo.me/123");
    expect(invalidate).toHaveBeenCalledWith({ queryKey: zaloKeys.installations("ws-1") });
  });

  it("surfaces a rejected link instead of swallowing it", async () => {
    vi.spyOn(zbsApi, "setZaloShareLink").mockImplementation(vi.fn().mockRejectedValue(new Error("bad link")));
    const { wrapper } = setup();
    const { result } = renderHook(() => useSetZaloShareLink("ws-1", "inst-1"), { wrapper });
    await act(async () => { await expect(result.current.mutateAsync("nope")).rejects.toThrow("bad link"); });
  });
});
