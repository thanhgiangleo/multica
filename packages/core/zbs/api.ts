// zbs: API calls for the fork (Telegram/Zalo guests, Zalo channel). They go
// through the shared ApiClient (`zbsRequest`) so auth and errors match.
import { api } from "../api";
import { parseWithFallback } from "../api/schema";
import * as S from "./schemas";
import type * as T from "./types";

export const zbsApi = {
  async createTelegramGuestInvite(
    workspaceId: string, installationId: string, alias: string,
  ): Promise<T.TelegramGuestInviteIssued> {
    const raw = await api.zbsRequest<unknown>(
      `/api/workspaces/${workspaceId}/telegram/installations/${installationId}/guest-invites`,
      { method: "POST", body: JSON.stringify({ alias }) },
    );
    return parseWithFallback(raw, S.TelegramGuestInviteIssuedSchema, S.EMPTY_TELEGRAM_GUEST_INVITE_ISSUED, {
      endpoint: "POST /api/workspaces/:id/telegram/installations/:id/guest-invites",
    });
  },

  async listTelegramGuestInvites(workspaceId: string, installationId: string): Promise<T.TelegramGuestInvite[]> {
    const raw = await api.zbsRequest<unknown>(
      `/api/workspaces/${workspaceId}/telegram/installations/${installationId}/guest-invites`,
    );
    return parseWithFallback(raw, S.TelegramGuestInvitesResponseSchema, S.EMPTY_TELEGRAM_GUEST_INVITES, {
      endpoint: "GET /api/workspaces/:id/telegram/installations/:id/guest-invites",
    }).invites;
  },

  async listTelegramGuests(workspaceId: string, installationId: string): Promise<T.TelegramGuest[]> {
    const raw = await api.zbsRequest<unknown>(
      `/api/workspaces/${workspaceId}/telegram/installations/${installationId}/guests`,
    );
    return parseWithFallback(raw, S.TelegramGuestsResponseSchema, S.EMPTY_TELEGRAM_GUESTS, {
      endpoint: "GET /api/workspaces/:id/telegram/installations/:id/guests",
    }).guests;
  },

  async revokeTelegramGuestInvite(workspaceId: string, installationId: string, inviteId: string): Promise<void> {
    await api.zbsRequest(
      `/api/workspaces/${workspaceId}/telegram/installations/${installationId}/guest-invites/${inviteId}`,
      { method: "DELETE" },
    );
  },

  async revokeTelegramGuest(workspaceId: string, installationId: string, guestId: string): Promise<void> {
    await api.zbsRequest(
      `/api/workspaces/${workspaceId}/telegram/installations/${installationId}/guests/${guestId}`,
      { method: "DELETE" },
    );
  },

  async createZaloGuestInvite(
    workspaceId: string, installationId: string, alias: string,
  ): Promise<T.ZaloGuestInviteIssued> {
    const raw = await api.zbsRequest<unknown>(
      `/api/workspaces/${workspaceId}/zalo/installations/${installationId}/guest-invites`,
      { method: "POST", body: JSON.stringify({ alias }) },
    );
    return parseWithFallback(raw, S.ZaloGuestInviteIssuedSchema, S.EMPTY_ZALO_GUEST_INVITE_ISSUED, {
      endpoint: "POST /api/workspaces/:id/zalo/installations/:id/guest-invites",
    });
  },

  async listZaloGuestInvites(workspaceId: string, installationId: string): Promise<T.ZaloGuestInvite[]> {
    const raw = await api.zbsRequest<unknown>(
      `/api/workspaces/${workspaceId}/zalo/installations/${installationId}/guest-invites`,
    );
    return parseWithFallback(raw, S.ZaloGuestInvitesResponseSchema, S.EMPTY_ZALO_GUEST_INVITES, {
      endpoint: "GET /api/workspaces/:id/zalo/installations/:id/guest-invites",
    }).invites;
  },

  async listZaloGuests(workspaceId: string, installationId: string): Promise<T.ZaloGuest[]> {
    const raw = await api.zbsRequest<unknown>(
      `/api/workspaces/${workspaceId}/zalo/installations/${installationId}/guests`,
    );
    return parseWithFallback(raw, S.ZaloGuestsResponseSchema, S.EMPTY_ZALO_GUESTS, {
      endpoint: "GET /api/workspaces/:id/zalo/installations/:id/guests",
    }).guests;
  },

  async revokeZaloGuestInvite(workspaceId: string, installationId: string, inviteId: string): Promise<void> {
    await api.zbsRequest(
      `/api/workspaces/${workspaceId}/zalo/installations/${installationId}/guest-invites/${inviteId}`,
      { method: "DELETE" },
    );
  },

  async revokeZaloGuest(workspaceId: string, installationId: string, guestId: string): Promise<void> {
    await api.zbsRequest(
      `/api/workspaces/${workspaceId}/zalo/installations/${installationId}/guests/${guestId}`,
      { method: "DELETE" },
    );
  },

  async listZaloInstallations(
    workspaceId: string,
  ): Promise<T.ListZaloInstallationsResponse> {
    const raw = await api.zbsRequest<unknown>(`/api/workspaces/${workspaceId}/zalo/installations`);
    return parseWithFallback(
      raw,
      S.ListZaloInstallationsResponseSchema,
      S.EMPTY_LIST_ZALO_INSTALLATIONS_RESPONSE,
      { endpoint: "GET /api/workspaces/:id/zalo/installations" },
    );
  },

  async registerZaloBot(
    workspaceId: string,
    agentId: string,
    body: T.RegisterZaloRequest,
  ): Promise<T.ZaloInstallation> {
    const search = new URLSearchParams({ agent_id: agentId });
    const raw = await api.zbsRequest<unknown>(
      `/api/workspaces/${workspaceId}/zalo/install?${search.toString()}`,
      {
        method: "POST",
        body: JSON.stringify(body),
      },
    );
    return parseWithFallback(raw, S.ZaloInstallationSchema, S.EMPTY_ZALO_INSTALLATION, {
      endpoint: "POST /api/workspaces/:id/zalo/install",
    });
  },

  async setZaloShareLink(workspaceId: string, installationId: string, shareLink: string): Promise<T.ZaloInstallation> {
    const raw = await api.zbsRequest<unknown>(
      `/api/workspaces/${workspaceId}/zalo/installations/${installationId}/share-link`,
      { method: "PUT", body: JSON.stringify({ share_link: shareLink }) },
    );
    return parseWithFallback(
      raw,
      S.SetZaloShareLinkResponseSchema,
      { installation: S.EMPTY_ZALO_INSTALLATION },
      { endpoint: "PUT /api/workspaces/:id/zalo/installations/:id/share-link" },
    ).installation;
  },

  async deleteZaloInstallation(workspaceId: string, installationId: string): Promise<void> {
    await api.zbsRequest(`/api/workspaces/${workspaceId}/zalo/installations/${installationId}`, {
      method: "DELETE",
    });
  },

  async redeemZaloBindingToken(token: string): Promise<T.RedeemZaloBindingTokenResponse> {
    const raw = await api.zbsRequest<unknown>(`/api/zalo/binding/redeem`, {
      method: "POST",
      body: JSON.stringify({ token }),
    });
    return parseWithFallback(
      raw,
      S.RedeemZaloBindingTokenResponseSchema,
      S.EMPTY_REDEEM_ZALO_BINDING_TOKEN_RESPONSE,
      { endpoint: "POST /api/zalo/binding/redeem" },
    );
  },
};
