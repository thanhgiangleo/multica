// @vitest-environment node
import { describe, expect, it } from "vitest";
import { parseWithFallback } from "../api/schema";
import {
  TelegramGuestInviteIssuedSchema, TelegramGuestInvitesResponseSchema,
  TelegramGuestsResponseSchema, EMPTY_TELEGRAM_GUEST_INVITE_ISSUED,
  EMPTY_TELEGRAM_GUEST_INVITES, EMPTY_TELEGRAM_GUESTS,
  ZaloGuestInvitesResponseSchema, ZaloGuestsResponseSchema,
  ZaloInstallationSchema, ListZaloInstallationsResponseSchema, RedeemZaloBindingTokenResponseSchema,
  EMPTY_ZALO_INSTALLATION, EMPTY_LIST_ZALO_INSTALLATIONS_RESPONSE, EMPTY_REDEEM_ZALO_BINDING_TOKEN_RESPONSE,
} from "./schemas";

describe("Telegram guest API schemas", () => {
  it("parses owner metadata without exposing a synthetic email", () => {
    const invite = {
      id: "invite", alias: "Visitor", issued_by_user_id: "owner", created_at: "2026-01-01",
      expires_at: "2026-01-02", consumed_at: null, revoked_at: null,
    };
    expect(TelegramGuestInviteIssuedSchema.parse({ invite, code: "single-use", deep_link: "https://t.me/bot?start=single-use" }).deep_link).toBe("https://t.me/bot?start=single-use");
    expect(TelegramGuestInvitesResponseSchema.parse({ invites: [invite] }).invites).toHaveLength(1);
    const guest = TelegramGuestsResponseSchema.parse({ guests: [{
      shadow_user_id: "shadow", telegram_user_id: "telegram", grant_generation: 1,
      alias: "Visitor", telegram_display_name: "Telegram user", granted_at: "2026-01-01", revoked_at: null,
    }] }).guests[0];
    expect(guest).not.toHaveProperty("email");
  });

  it("falls back on malformed create and list responses", () => {
    expect(parseWithFallback({ invite: {}, code: 123, deep_link: 44 }, TelegramGuestInviteIssuedSchema,
      EMPTY_TELEGRAM_GUEST_INVITE_ISSUED, { endpoint: "POST guest-invites" })).toEqual(EMPTY_TELEGRAM_GUEST_INVITE_ISSUED);
    expect(parseWithFallback({ invites: null }, TelegramGuestInvitesResponseSchema,
      EMPTY_TELEGRAM_GUEST_INVITES, { endpoint: "GET guest-invites" })).toEqual(EMPTY_TELEGRAM_GUEST_INVITES);
    expect(parseWithFallback({ guests: [null] }, TelegramGuestsResponseSchema,
      EMPTY_TELEGRAM_GUESTS, { endpoint: "GET guests" })).toEqual(EMPTY_TELEGRAM_GUESTS);
  });

  it("drops one malformed row without hiding the other guests or invites", () => {
    const guests = TelegramGuestsResponseSchema.parse({ guests: [
      { shadow_user_id: "shadow-1", alias: "First" },
      { alias: "No id" },
      null,
      { shadow_user_id: "shadow-2", alias: "Second" },
    ] }).guests;
    expect(guests.map((guest) => guest.shadow_user_id)).toEqual(["shadow-1", "shadow-2"]);

    const invites = TelegramGuestInvitesResponseSchema.parse({ invites: [
      { id: "invite-1", alias: "First" },
      { alias: "Cannot be revoked without an id" },
      { id: 7 },
    ] }).invites;
    expect(invites.map((invite) => invite.id)).toEqual(["invite-1"]);
  });
});

describe("Zalo guest API schemas", () => {
  it("drops one malformed row without hiding the other guests or invites", () => {
    const guests = ZaloGuestsResponseSchema.parse({ guests: [
      { shadow_user_id: "shadow-1", alias: "First" },
      { alias: "No id" },
      { shadow_user_id: "shadow-2", alias: "Second" },
    ] }).guests;
    expect(guests.map((guest) => guest.shadow_user_id)).toEqual(["shadow-1", "shadow-2"]);

    const invites = ZaloGuestInvitesResponseSchema.parse({ invites: [
      { id: "invite-1" },
      { alias: "no id" },
    ] }).invites;
    expect(invites.map((invite) => invite.id)).toEqual(["invite-1"]);
  });
});

// Zalo mirrors Telegram's connect/disabled/revoked decisions, keyed by
// Zalo Bot Platform identity (bot_id / bot_name / account_name).
describe("Zalo installation schemas", () => {
  it("parses a well-formed installation", () => {
    const parsed = ZaloInstallationSchema.parse({
      id: "i1",
      workspace_id: "w1",
      agent_id: "a1",
      bot_id: "zbot-1",
      bot_name: "Multica Zalo Bot",
      account_name: "multica_oa",
      installer_user_id: "u1",
      status: "active",
    });
    expect(parsed.bot_id).toBe("zbot-1");
    expect(parsed.bot_name).toBe("Multica Zalo Bot");
    expect(parsed.account_name).toBe("multica_oa");
    expect(parsed.status).toBe("active");
  });

  it("keeps the owner-supplied share link and defaults it to empty", () => {
    expect(ZaloInstallationSchema.parse({ id: "i1", share_link: "https://zalo.me/123" }).share_link).toBe("https://zalo.me/123");
    // Older backends do not send the field at all.
    expect(ZaloInstallationSchema.parse({ id: "i1" }).share_link).toBe("");
  });

  it("defaults incomplete data to the disconnected state", () => {
    const parsed = ZaloInstallationSchema.parse({ id: "i1" });
    expect(parsed.status).toBe("revoked");
    expect(parsed.bot_id).toBe("");
    expect(parsed.bot_name).toBe("");
    expect(parsed.account_name).toBeUndefined();

    const list = ListZaloInstallationsResponseSchema.parse({});
    expect(list.installations).toEqual([]);
    expect(list.configured).toBe(false);
    expect(list.install_supported === true).toBe(false);
  });

  it("falls back safely for malformed list, install, and redeem responses", () => {
    expect(
      parseWithFallback(
        "not json",
        ListZaloInstallationsResponseSchema,
        EMPTY_LIST_ZALO_INSTALLATIONS_RESPONSE,
        { endpoint: "GET /api/workspaces/:id/zalo/installations" },
      ),
    ).toEqual(EMPTY_LIST_ZALO_INSTALLATIONS_RESPONSE);

    expect(
      parseWithFallback(42, ZaloInstallationSchema, EMPTY_ZALO_INSTALLATION, {
        endpoint: "POST /api/workspaces/:id/zalo/install",
      }),
    ).toEqual(EMPTY_ZALO_INSTALLATION);

    expect(
      parseWithFallback(
        null,
        RedeemZaloBindingTokenResponseSchema,
        EMPTY_REDEEM_ZALO_BINDING_TOKEN_RESPONSE,
        { endpoint: "POST /api/zalo/binding/redeem" },
      ),
    ).toEqual(EMPTY_REDEEM_ZALO_BINDING_TOKEN_RESPONSE);

    const redeem = RedeemZaloBindingTokenResponseSchema.parse({});
    expect(redeem.zalo_user_id).toBe("");
  });
});

// Zalo guest contracts keep the one-time secret out of later list responses.
describe("Zalo guest API schemas", () => {
  it("parses a one-time code without a Telegram deep link", async () => {
    const { ZaloGuestInviteIssuedSchema, ZaloGuestInvitesResponseSchema, ZaloGuestsResponseSchema } = await import("./schemas");
    const invite = { id: "invite", alias: "Visitor", issued_by_user_id: "owner", created_at: "2026-01-01", expires_at: "2026-01-02", consumed_at: null, revoked_at: null };
    expect(ZaloGuestInviteIssuedSchema.parse({ invite, code: "single-use" })).toMatchObject({ invite, code: "single-use" });
    expect(ZaloGuestInvitesResponseSchema.parse({ invites: [invite] }).invites[0]).not.toHaveProperty("code");
    const guest = ZaloGuestsResponseSchema.parse({ guests: [{ shadow_user_id: "shadow", zalo_user_id: "zalo", alias: "Visitor" }] }).guests[0];
    expect(guest).not.toHaveProperty("email");
  });

  it("falls back on malformed create and list responses", async () => {
    const { ZaloGuestInviteIssuedSchema, ZaloGuestInvitesResponseSchema, ZaloGuestsResponseSchema, EMPTY_ZALO_GUEST_INVITE_ISSUED, EMPTY_ZALO_GUEST_INVITES, EMPTY_ZALO_GUESTS } = await import("./schemas");
    expect(parseWithFallback({ invite: {}, code: 123 }, ZaloGuestInviteIssuedSchema, EMPTY_ZALO_GUEST_INVITE_ISSUED, { endpoint: "POST zalo guest-invites" })).toEqual(EMPTY_ZALO_GUEST_INVITE_ISSUED);
    expect(parseWithFallback({ invites: null }, ZaloGuestInvitesResponseSchema, EMPTY_ZALO_GUEST_INVITES, { endpoint: "GET zalo guest-invites" })).toEqual(EMPTY_ZALO_GUEST_INVITES);
    expect(parseWithFallback({ guests: [null] }, ZaloGuestsResponseSchema, EMPTY_ZALO_GUESTS, { endpoint: "GET zalo guests" })).toEqual(EMPTY_ZALO_GUESTS);
  });
});
