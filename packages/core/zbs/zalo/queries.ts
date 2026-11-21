import { queryOptions } from "@tanstack/react-query";
import { zbsApi } from "../api";

/** Query key namespace for everything Zalo-installation-related. Realtime
 * sync invalidates `installations(wsId)` on `zalo_installation:*` events
 * so the Settings panel updates without a manual refetch. */
export const zaloKeys = {
  all: (wsId: string) => ["zalo", wsId] as const,
  installations: (wsId: string) => [...zaloKeys.all(wsId), "installations"] as const,
  guestInvites: (wsId: string, installationId: string) => [...zaloKeys.all(wsId), "guest-invites", installationId] as const,
  guests: (wsId: string, installationId: string) => [...zaloKeys.all(wsId), "guests", installationId] as const,
};

export const zaloInstallationsOptions = (wsId: string) =>
  queryOptions({
    queryKey: zaloKeys.installations(wsId),
    queryFn: () => zbsApi.listZaloInstallations(wsId),
    enabled: !!wsId,
  });

export const zaloGuestInvitesOptions = (wsId: string, installationId: string) =>
  queryOptions({
    queryKey: zaloKeys.guestInvites(wsId, installationId),
    queryFn: () => zbsApi.listZaloGuestInvites(wsId, installationId),
    enabled: !!wsId && !!installationId,
  });

export const zaloGuestsOptions = (wsId: string, installationId: string) =>
  queryOptions({
    queryKey: zaloKeys.guests(wsId, installationId),
    queryFn: () => zbsApi.listZaloGuests(wsId, installationId),
    enabled: !!wsId && !!installationId,
  });
