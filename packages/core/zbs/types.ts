/** A Zalo bot installation bound to a single Multica agent.
 *
 * Wire shape mirrors `ZaloInstallationResponse` in
 * `server/internal/handler/zalo.go`. New fields the backend adds in the
 * future MUST default to optional so older desktop builds keep parsing the
 * response — see CLAUDE.md → API Compatibility. */
export interface ZaloInstallation {
  id: string;
  workspace_id: string;
  agent_id: string;
  /** The bot's Zalo id verified by getMe, as a string. */
  bot_id: string;
  /** The bot's Zalo display name. */
  bot_name: string;
  account_name?: string;
  /** Owner-supplied https://zalo.me/<id> chat link handed to guests; empty
   * when none was saved. Zalo gives no way to derive it from the bot token. */
  share_link?: string;
  installer_user_id: string;
  status: "active" | "revoked" | string;
  installed_at: string;
  created_at: string;
  updated_at: string;
}

export interface ListZaloInstallationsResponse {
  installations: ZaloInstallation[];
  /** Whether the deployment has the at-rest secret key configured. When false
   * the connect entry points are hidden and the panel renders an "ask the
   * operator to enable Zalo" state. */
  configured: boolean;
  /** Whether the install path is available (true whenever Zalo is
   * configured — a pasted Zalo Bot Platform token needs no hosted credential).
   * Optional so an older desktop build that predates it treats it as off. */
  install_supported?: boolean;
}

/** Owner-only guest metadata: invitation secrets and synthetic emails are never listed. */
export interface ZaloGuestInvite {
  id: string;
  alias: string;
  issued_by_user_id: string;
  created_at: string;
  expires_at: string;
  consumed_at: string | null;
  revoked_at: string | null;
}

export interface ZaloGuest {
  shadow_user_id: string;
  zalo_user_id: string;
  grant_generation: number;
  alias: string;
  zalo_display_name: string;
  granted_at: string;
  revoked_at: string | null;
}

export interface ZaloGuestInviteIssued {
  invite: ZaloGuestInvite;
  code: string;
}

/** Request body for a bot install: the token the admin pastes from
 * @Zalo Bot Platform. The backend validates it live (getMe) before persisting. */
export interface RegisterZaloRequest {
  bot_token: string;
}

/** Post-redemption echo: the Zalo user id the token carried is now bound
 * to the logged-in Multica user in this workspace/installation. */
export interface RedeemZaloBindingTokenResponse {
  workspace_id: string;
  installation_id: string;
  zalo_user_id: string;
}

/** Owner-only guest access metadata. Neither list contains invitation codes or synthetic emails. */
export interface TelegramGuestInvite {
  id: string;
  alias: string;
  issued_by_user_id: string;
  created_at: string;
  expires_at: string;
  consumed_at: string | null;
  revoked_at: string | null;
}

export interface TelegramGuest {
  shadow_user_id: string;
  telegram_user_id: string;
  grant_generation: number;
  alias: string;
  telegram_display_name: string;
  granted_at: string;
  revoked_at: string | null;
}

export interface TelegramGuestInviteIssued {
  invite: TelegramGuestInvite;
  code: string;
  deep_link: string;
}
