import { queryOptions } from "@tanstack/react-query";
import { telegramKeys } from "../../telegram/queries";
import { zbsApi } from "../api";

/** Guest keys sit under the upstream Telegram namespace, so invalidating
 * `telegramKeys.all(wsId)` still refreshes them. */
export const telegramGuestKeys = {
  guestInvites: (wsId: string, installationId: string) => [...telegramKeys.all(wsId), "guest-invites", installationId] as const,
  guests: (wsId: string, installationId: string) => [...telegramKeys.all(wsId), "guests", installationId] as const,
};

export const telegramGuestInvitesOptions = (wsId: string, installationId: string) =>
  queryOptions({
    queryKey: telegramGuestKeys.guestInvites(wsId, installationId),
    queryFn: () => zbsApi.listTelegramGuestInvites(wsId, installationId),
    enabled: !!wsId && !!installationId,
  });

export const telegramGuestsOptions = (wsId: string, installationId: string) =>
  queryOptions({
    queryKey: telegramGuestKeys.guests(wsId, installationId),
    queryFn: () => zbsApi.listTelegramGuests(wsId, installationId),
    enabled: !!wsId && !!installationId,
  });
