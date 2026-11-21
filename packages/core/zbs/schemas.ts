// zbs: zod schemas for the fork's API (Telegram/Zalo guests, Zalo channel).
import { z } from "zod";
import type {
  ListZaloInstallationsResponse,
  RedeemZaloBindingTokenResponse,
  TelegramGuest,
  TelegramGuestInvite,
  TelegramGuestInviteIssued,
  ZaloGuest,
  ZaloGuestInvite,
  ZaloGuestInviteIssued,
  ZaloInstallation,
} from "./types";

// Owner guest lists drop a malformed row instead of failing the whole list:
// one bad grant must not show "No guests yet" and hide every revoke control.
// An invite without an id cannot be revoked, so it is dropped too.
function guestRows<T>(row: z.ZodType<T>, keep: (value: T) => boolean) {
  return z.array(z.unknown()).transform((rows) =>
    rows.flatMap((item) => {
      const parsed = row.safeParse(item);
      return parsed.success && keep(parsed.data) ? [parsed.data] : [];
    }),
  );
}

export const TelegramGuestInviteSchema = z.object({
  id: z.string().default(""),
  alias: z.string().default(""),
  issued_by_user_id: z.string().default(""),
  created_at: z.string().default(""),
  expires_at: z.string().default(""),
  consumed_at: z.string().nullable().default(null),
  revoked_at: z.string().nullable().default(null),
}).loose();

export const TelegramGuestSchema = z.object({
  shadow_user_id: z.string(),
  telegram_user_id: z.string().default(""),
  grant_generation: z.number().default(0),
  alias: z.string().default(""),
  telegram_display_name: z.string().default(""),
  granted_at: z.string().default(""),
  revoked_at: z.string().nullable().default(null),
}).loose();

export const TelegramGuestInviteIssuedSchema = z.object({
  invite: TelegramGuestInviteSchema,
  code: z.string(),
  deep_link: z.string(),
}).loose();

export const TelegramGuestInvitesResponseSchema = z.object({
  invites: guestRows(TelegramGuestInviteSchema, (invite) => invite.id !== "").default([]),
}).loose();

export const TelegramGuestsResponseSchema = z.object({
  guests: guestRows(TelegramGuestSchema, () => true).default([]),
}).loose();

export const EMPTY_TELEGRAM_GUEST_INVITES: { invites: TelegramGuestInvite[] } = { invites: [] };
export const EMPTY_TELEGRAM_GUESTS: { guests: TelegramGuest[] } = { guests: [] };
export const EMPTY_TELEGRAM_GUEST_INVITE_ISSUED: TelegramGuestInviteIssued = {
  invite: { id: "", alias: "", issued_by_user_id: "", created_at: "", expires_at: "", consumed_at: null, revoked_at: null }, code: "", deep_link: "",
};

export const ZaloGuestInviteSchema = z.object({
  id: z.string().default(""),
  alias: z.string().default(""),
  issued_by_user_id: z.string().default(""),
  created_at: z.string().default(""),
  expires_at: z.string().default(""),
  consumed_at: z.string().nullable().default(null),
  revoked_at: z.string().nullable().default(null),
}).loose();

export const ZaloGuestSchema = z.object({
  shadow_user_id: z.string(),
  zalo_user_id: z.string().default(""),
  grant_generation: z.number().default(0),
  alias: z.string().default(""),
  zalo_display_name: z.string().default(""),
  granted_at: z.string().default(""),
  revoked_at: z.string().nullable().default(null),
}).loose();

export const ZaloGuestInviteIssuedSchema = z.object({
  invite: ZaloGuestInviteSchema,
  code: z.string(),
}).loose();

export const ZaloGuestInvitesResponseSchema = z.object({
  invites: guestRows(ZaloGuestInviteSchema, (invite) => invite.id !== "").default([]),
}).loose();

export const ZaloGuestsResponseSchema = z.object({
  guests: guestRows(ZaloGuestSchema, () => true).default([]),
}).loose();

export const EMPTY_ZALO_GUEST_INVITES: { invites: ZaloGuestInvite[] } = { invites: [] };
export const EMPTY_ZALO_GUESTS: { guests: ZaloGuest[] } = { guests: [] };
export const EMPTY_ZALO_GUEST_INVITE_ISSUED: ZaloGuestInviteIssued = {
  invite: { id: "", alias: "", issued_by_user_id: "", created_at: "", expires_at: "", consumed_at: null, revoked_at: null }, code: "",
};

export const ZaloInstallationSchema = z.object({
  id: z.string(),
  workspace_id: z.string().default(""),
  agent_id: z.string().default(""),
  bot_id: z.string().default(""),
  bot_name: z.string().default(""),
  account_name: z.string().optional(),
  share_link: z.string().default(""),
  installer_user_id: z.string().default(""),
  status: z.string().default("revoked"),
  installed_at: z.string().default(""),
  created_at: z.string().default(""),
  updated_at: z.string().default(""),
}).loose();

export const EMPTY_ZALO_INSTALLATION: ZaloInstallation = {
  id: "",
  workspace_id: "",
  agent_id: "",
  bot_id: "",
  bot_name: "",
  installer_user_id: "",
  status: "revoked",
  installed_at: "",
  created_at: "",
  updated_at: "",
};

export const SetZaloShareLinkResponseSchema = z.object({
  installation: ZaloInstallationSchema,
}).loose();

export const ListZaloInstallationsResponseSchema = z.object({
  installations: z.array(ZaloInstallationSchema).default([]),
  configured: z.boolean().default(false),
  install_supported: z.boolean().optional(),
}).loose();

export const EMPTY_LIST_ZALO_INSTALLATIONS_RESPONSE: ListZaloInstallationsResponse = {
  installations: [],
  configured: false,
};

export const RedeemZaloBindingTokenResponseSchema = z.object({
  workspace_id: z.string().default(""),
  installation_id: z.string().default(""),
  zalo_user_id: z.string().default(""),
}).loose();

export const EMPTY_REDEEM_ZALO_BINDING_TOKEN_RESPONSE: RedeemZaloBindingTokenResponse = {
  workspace_id: "",
  installation_id: "",
  zalo_user_id: "",
};
