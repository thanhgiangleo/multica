import { useMutation, useQueryClient } from "@tanstack/react-query";
import { zbsApi } from "../api";
import { telegramGuestKeys } from "./queries";

/**
 * Issues a one-time Telegram guest invite. The returned code is a secret shown
 * once: `gcTime: 0` drops the settled mutation from the MutationCache as soon
 * as no observer holds it, and callers must copy the result into component
 * state and `reset()` the mutation. It is never written to a query cache.
 * The list is invalidated (not optimistically patched) on settle because the
 * server may have created an invite even when the response is unusable.
 */
export function useCreateTelegramGuestInvite(wsId: string, installationId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (alias: string) => zbsApi.createTelegramGuestInvite(wsId, installationId, alias),
    gcTime: 0,
    onSettled: () => qc.invalidateQueries({ queryKey: telegramGuestKeys.guestInvites(wsId, installationId) }),
  });
}

/** Revokes a pending Telegram invite; awaits the server, then refetches invites. */
export function useRevokeTelegramGuestInvite(wsId: string, installationId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (inviteId: string) => zbsApi.revokeTelegramGuestInvite(wsId, installationId, inviteId),
    onSettled: () => qc.invalidateQueries({ queryKey: telegramGuestKeys.guestInvites(wsId, installationId) }),
  });
}

/** Revokes a redeemed Telegram guest grant; awaits the server, then refetches guests. */
export function useRevokeTelegramGuest(wsId: string, installationId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (shadowUserId: string) => zbsApi.revokeTelegramGuest(wsId, installationId, shadowUserId),
    onSettled: () => qc.invalidateQueries({ queryKey: telegramGuestKeys.guests(wsId, installationId) }),
  });
}
