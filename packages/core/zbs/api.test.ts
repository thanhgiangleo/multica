// @vitest-environment node
import { describe, expect, it, vi } from "vitest";

const { zbsRequest } = vi.hoisted(() => ({ zbsRequest: vi.fn() }));
vi.mock("../api", () => ({ api: { zbsRequest } }));

import { zbsApi } from "./api";

describe("zbsApi", () => {
  it("lists Telegram guests through the shared client and parses each row", async () => {
    zbsRequest.mockResolvedValueOnce({ guests: [{ shadow_user_id: "s1", alias: "A" }, { alias: "no id" }] });
    const guests = await zbsApi.listTelegramGuests("ws1", "inst1");
    expect(zbsRequest).toHaveBeenCalledWith("/api/workspaces/ws1/telegram/installations/inst1/guests");
    expect(guests.map((g) => g.shadow_user_id)).toEqual(["s1"]);
  });

  it("issues a Zalo invite with the alias in the body", async () => {
    zbsRequest.mockResolvedValueOnce({ invite: { id: "i1" }, code: "c" });
    await zbsApi.createZaloGuestInvite("ws1", "inst1", "Alias");
    expect(zbsRequest).toHaveBeenCalledWith(
      "/api/workspaces/ws1/zalo/installations/inst1/guest-invites",
      { method: "POST", body: JSON.stringify({ alias: "Alias" }) },
    );
  });

  it("saves the Zalo bot share link with PUT and parses the returned installation", async () => {
    zbsRequest.mockResolvedValueOnce({ installation: { id: "inst1", status: "active", share_link: "https://zalo.me/123" } });
    const saved = await zbsApi.setZaloShareLink("ws1", "inst1", "https://zalo.me/123");
    expect(zbsRequest).toHaveBeenCalledWith(
      "/api/workspaces/ws1/zalo/installations/inst1/share-link",
      { method: "PUT", body: JSON.stringify({ share_link: "https://zalo.me/123" }) },
    );
    expect(saved.share_link).toBe("https://zalo.me/123");
  });
});
