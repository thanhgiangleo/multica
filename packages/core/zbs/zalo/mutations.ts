import { useMutation, useQueryClient } from "@tanstack/react-query";
import { zbsApi } from "../api";
import { zaloKeys } from "./queries";

/**
 * Issues a one-time Zalo guest invite. The returned code is a secret shown
 * once: `gcTime: 0` drops the settled mutation from the MutationCache as soon
 * as no observer holds it, and callers must copy the result into component
 * state and `reset()` the mutation. It is never written to a query cache.
 * The list is invalidated (not optimistically patched) on settle because the
 * server may have created an invite even when the response is unusable.
 */
export function useCreateZaloGuestInvite(wsId: string, installationId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (alias: string) => zbsApi.createZaloGuestInvite(wsId, installationId, alias),
    gcTime: 0,
    onSettled: () => qc.invalidateQueries({ queryKey: zaloKeys.guestInvites(wsId, installationId) }),
  });
}

/** Revokes a pending Zalo invite; awaits the server, then refetches invites. */
export function useRevokeZaloGuestInvite(wsId: string, installationId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (inviteId: string) => zbsApi.revokeZaloGuestInvite(wsId, installationId, inviteId),
    onSettled: () => qc.invalidateQueries({ queryKey: zaloKeys.guestInvites(wsId, installationId) }),
  });
}

/** Revokes a redeemed Zalo guest grant; awaits the server, then refetches guests. */
export function useRevokeZaloGuest(wsId: string, installationId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (shadowUserId: string) => zbsApi.revokeZaloGuest(wsId, installationId, shadowUserId),
    onSettled: () => qc.invalidateQueries({ queryKey: zaloKeys.guests(wsId, installationId) }),
  });
}

/**
 * Saves (or, with an empty string, clears) the bot's chat link. The link lives
 * on the installation row, so the installations list is refetched once the
 * server has accepted it; a rejected link surfaces to the caller untouched.
 */
export function useSetZaloShareLink(wsId: string, installationId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (shareLink: string) => zbsApi.setZaloShareLink(wsId, installationId, shareLink),
    onSuccess: () => qc.invalidateQueries({ queryKey: zaloKeys.installations(wsId) }),
  });
}
