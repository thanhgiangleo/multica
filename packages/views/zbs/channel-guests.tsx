"use client";

import { useState, type ReactNode } from "react";
import type { UseMutationResult } from "@tanstack/react-query";
import { toast } from "sonner";
import { errorCode } from "@multica/core/api";
import { Button } from "@multica/ui/components/ui/button";
import { Input } from "@multica/ui/components/ui/input";
import { Label } from "@multica/ui/components/ui/label";
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from "@multica/ui/components/ui/dialog";
import {
  AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent,
  AlertDialogDescription, AlertDialogFooter, AlertDialogHeader, AlertDialogTitle,
} from "@multica/ui/components/ui/alert-dialog";
import { useT } from "../i18n";

const ALIAS_MAX_LENGTH = 80;
/** Server refusal when the agent is not workspace-shared (guests follow member policy). */
const AGENT_NOT_SHARED_CODE = "agent_not_shared_with_workspace";

/** Mirrors the server rule: trimmed alias of 1–80 Unicode code points (Go runes). */
export function normalizeGuestAlias(alias: string): string | null {
  const name = alias.trim();
  const length = [...name].length;
  return length >= 1 && length <= ALIAS_MAX_LENGTH ? name : null;
}

export interface ChannelGuestInviteRow {
  id: string;
  alias: string;
  expires_at: string;
  consumed_at: string | null;
  revoked_at: string | null;
}

export interface ChannelGuestRow {
  shadow_user_id: string;
  alias: string;
  revoked_at: string | null;
}

export interface ChannelGuestIssuedInvite {
  invite: { id: string };
  code: string;
}

interface ListResult<T> {
  data?: T[];
  isError: boolean;
}

/** Everything that differs between guest-capable channels. Hooks are module-level
 * functions so each wrapper passes a stable adapter. */
export interface ChannelGuestsAdapter<
  TInvite extends ChannelGuestInviteRow,
  TGuest extends ChannelGuestRow,
  TIssued extends ChannelGuestIssuedInvite,
> {
  /** Settings i18n namespace that holds the shared guest_* keys. */
  channel: "telegram" | "zalo";
  useInvites: (wsId: string, installationId: string) => ListResult<TInvite>;
  useGuests: (wsId: string, installationId: string) => ListResult<TGuest>;
  useCreateInvite: (wsId: string, installationId: string) => UseMutationResult<TIssued, Error, string>;
  useRevokeInvite: (wsId: string, installationId: string) => UseMutationResult<void, Error, string>;
  useRevokeGuest: (wsId: string, installationId: string) => UseMutationResult<void, Error, string>;
  /** A malformed response falls back to empty fields; it must not open the code dialog. */
  isIssuedUsable: (issued: TIssued) => boolean;
  guestDetail: (guest: TGuest) => string;
}

export interface ChannelGuestCopyAction {
  label: string;
  value: string;
}

export function guestInviteIsOpen(invite: ChannelGuestInviteRow, now = Date.now()): boolean {
  return !invite.revoked_at && !invite.consumed_at && Date.parse(invite.expires_at) > now;
}

/** Wrappers key this component by workspace and installation so a switch
 * remounts it and drops any one-time code still on screen. */
export function ChannelGuests<
  TInvite extends ChannelGuestInviteRow,
  TGuest extends ChannelGuestRow,
  TIssued extends ChannelGuestIssuedInvite,
>({
  wsId,
  installationId,
  guestsAllowed,
  adapter,
  codeInstruction,
  copyActions,
  settings,
}: {
  wsId: string;
  installationId: string;
  /** Mirrors the server guest policy (agentAllowsGuests); gates issuing only, never revoking. */
  guestsAllowed: boolean;
  adapter: ChannelGuestsAdapter<TInvite, TGuest, TIssued>;
  /** Optional channel-specific redemption hint shown under the code. */
  codeInstruction?: string;
  copyActions: (issued: TIssued) => ChannelGuestCopyAction[];
  /** Optional channel-specific controls shown above the invite form. */
  settings?: ReactNode;
}) {
  const { t } = useT("zbs");
  const { t: tc } = useT("common");
  const channel = adapter.channel;
  const invitesQuery = adapter.useInvites(wsId, installationId);
  const guestsQuery = adapter.useGuests(wsId, installationId);
  const createInvite = adapter.useCreateInvite(wsId, installationId);
  const revokeInvite = adapter.useRevokeInvite(wsId, installationId);
  const revokeGuest = adapter.useRevokeGuest(wsId, installationId);
  const invites = invitesQuery.data ?? [];
  const guests = guestsQuery.data ?? [];
  const [alias, setAlias] = useState("");
  // The one-time code lives only here; closing the dialog drops it for good.
  const [issued, setIssued] = useState<TIssued | null>(null);
  const [copied, setCopied] = useState(false);
  const [confirmDiscard, setConfirmDiscard] = useState(false);
  const [revoke, setRevoke] = useState<{ type: "invite" | "guest"; id: string; alias: string } | null>(null);
  const pending = createInvite.isPending || revokeInvite.isPending || revokeGuest.isPending;
  const actionFailed = t(($) => $.guests[channel].guest_action_failed);

  function toastError(error: unknown) {
    if (errorCode(error) === AGENT_NOT_SHARED_CODE) {
      // The agent's permission changed after this page loaded; show our own sentence.
      toast.error(t(($) => $.guests[channel].guest_agent_not_shared));
      return;
    }
    toast.error(error instanceof Error && error.message ? error.message : actionFailed);
  }

  const validAlias = normalizeGuestAlias(alias);

  function showIssued(next: TIssued | null) {
    setIssued(next);
    setCopied(false);
    setConfirmDiscard(false);
  }

  // Escape and "Done" route here: an uncopied code needs an explicit second step.
  function requestCloseCode() {
    if (copied || confirmDiscard) showIssued(null);
    else setConfirmDiscard(true);
  }

  async function submitInvite() {
    const name = validAlias;
    if (!name || pending || !guestsAllowed) return;
    try {
      const result = await createInvite.mutateAsync(name);
      // Keep the secret out of the mutation cache: it is copied to state, then dropped.
      createInvite.reset();
      if (!adapter.isIssuedUsable(result)) {
        toast.error(actionFailed);
        return;
      }
      showIssued(result);
      setAlias("");
    } catch (error) {
      toastError(error);
    }
  }

  async function confirmRevoke() {
    if (!revoke || pending) return;
    try {
      if (revoke.type === "invite") await revokeInvite.mutateAsync(revoke.id);
      else await revokeGuest.mutateAsync(revoke.id);
      setRevoke(null);
    } catch (error) {
      toastError(error);
    }
  }

  async function copy(value: string) {
    if (!value) return;
    try {
      await navigator.clipboard.writeText(value);
      setCopied(true);
      setConfirmDiscard(false);
      toast.success(t(($) => $.guests[channel].guest_copied));
    } catch {
      toast.error(t(($) => $.guests[channel].guest_copy_failed));
    }
  }

  const status = (revokedAt: string | null, consumedAt?: string | null, expiresAt?: string) =>
    revokedAt ? t(($) => $.guests[channel].guest_revoked) : consumedAt ? t(($) => $.guests[channel].guest_used) :
      expiresAt && Date.parse(expiresAt) <= Date.now() ? t(($) => $.guests[channel].guest_expired) : t(($) => $.guests[channel].guest_active);

  const aliasInputId = `${channel}-guest-alias-${installationId}`;
  const aliasHintId = `${aliasInputId}-hint`;
  const notSharedId = `${aliasInputId}-not-shared`;
  const aliasTooLong = alias.trim() !== "" && validAlias === null;

  return (
    <div className="space-y-4 border-t px-4 py-4">
      <div className="space-y-1">
        <h4 className="text-body font-medium">{t(($) => $.guests[channel].guests_title)}</h4>
        <p className="text-caption text-muted-foreground">{t(($) => $.guests[channel].guests_warning)}</p>
      </div>
      {!guestsAllowed && (
        <p id={notSharedId} role="note" className="rounded-md bg-muted p-2 text-caption text-muted-foreground">
          {t(($) => $.guests[channel].guest_agent_not_shared)}
        </p>
      )}
      {settings}
      <div className="min-w-48 space-y-1">
        <Label htmlFor={aliasInputId}>{t(($) => $.guests[channel].guest_alias)}</Label>
        <div className="flex gap-2">
          <Input
            id={aliasInputId}
            className="flex-1"
            value={alias}
            disabled={!guestsAllowed}
            aria-describedby={guestsAllowed ? aliasHintId : `${notSharedId} ${aliasHintId}`}
            aria-invalid={aliasTooLong || undefined}
            onChange={(event) => setAlias(event.target.value)}
          />
          <Button
            disabled={!guestsAllowed || !validAlias || pending}
            aria-describedby={guestsAllowed ? aliasHintId : `${notSharedId} ${aliasHintId}`}
            onClick={() => void submitInvite()}>{t(($) => $.guests[channel].guest_create)}</Button>
        </div>
        <p id={aliasHintId} className={aliasTooLong ? "text-caption text-destructive" : "text-caption text-muted-foreground"}>
          {t(($) => $.guests[channel].guest_alias_hint)}
        </p>
      </div>
      {(invitesQuery.isError || guestsQuery.isError) && (
        <p role="alert" className="text-caption text-destructive">{t(($) => $.guests[channel].guest_load_failed)}</p>
      )}
      <div className="space-y-2">
        <h5 className="text-caption font-medium">{t(($) => $.guests[channel].guest_invites)}</h5>
        {invites.length === 0 && <p className="text-caption text-muted-foreground">{t(($) => $.guests[channel].guest_empty_invites)}</p>}
        {invites.map((invite) => (
          <div key={invite.id} className="flex items-center justify-between gap-2 rounded-md border p-2 text-caption">
            <span className="min-w-0 truncate">{invite.alias} · {status(invite.revoked_at, invite.consumed_at, invite.expires_at)}</span>
            {guestInviteIsOpen(invite) && (
              <Button
                size="sm"
                variant="outline"
                aria-label={t(($) => $.guests[channel].guest_revoke_label, { alias: invite.alias })}
                onClick={() => setRevoke({ type: "invite", id: invite.id, alias: invite.alias })}
              >
                {t(($) => $.guests[channel].guest_revoke)}
              </Button>
            )}
          </div>
        ))}
      </div>
      <div className="space-y-2">
        <h5 className="text-caption font-medium">{t(($) => $.guests[channel].guest_people)}</h5>
        {guests.length === 0 && <p className="text-caption text-muted-foreground">{t(($) => $.guests[channel].guest_empty_people)}</p>}
        {guests.map((guest) => {
          const detail = adapter.guestDetail(guest);
          return (
            <div key={guest.shadow_user_id} className="flex items-center justify-between gap-2 rounded-md border p-2 text-caption">
              <span className="min-w-0 truncate">{guest.alias}{detail ? ` · ${detail}` : ""} · {status(guest.revoked_at)}</span>
              {!guest.revoked_at && (
                <Button
                  size="sm"
                  variant="outline"
                  aria-label={t(($) => $.guests[channel].guest_revoke_label, { alias: guest.alias })}
                  onClick={() => setRevoke({ type: "guest", id: guest.shadow_user_id, alias: guest.alias })}
                >
                  {t(($) => $.guests[channel].guest_revoke)}
                </Button>
              )}
            </div>
          );
        })}
      </div>
      {/* The code is never shown again: outside clicks are ignored, and closing
          before anything was copied asks for an explicit second confirmation. */}
      <Dialog open={issued !== null} disablePointerDismissal onOpenChange={(open) => { if (!open) requestCloseCode(); }}>
        <DialogContent showCloseButton={false}>
          <DialogHeader><DialogTitle>{t(($) => $.guests[channel].guest_code_title)}</DialogTitle></DialogHeader>
          <p className="text-caption text-muted-foreground">{t(($) => $.guests[channel].guest_code_warning)}</p>
          {codeInstruction && <p className="text-caption text-muted-foreground">{codeInstruction}</p>}
          <p className="break-all rounded-md bg-muted p-3 font-mono text-body" data-testid={`${channel}-guest-code`}>{issued?.code}</p>
          {issued && copyActions(issued).map((action) => (
            <Button key={action.label} onClick={() => void copy(action.value)}>{action.label}</Button>
          ))}
          {confirmDiscard && (
            <p role="alert" className="text-caption text-destructive">{t(($) => $.guests[channel].guest_code_discard_warning)}</p>
          )}
          <DialogFooter>
            {confirmDiscard ? (
              <>
                <Button variant="outline" onClick={() => setConfirmDiscard(false)}>{t(($) => $.guests[channel].guest_code_back)}</Button>
                <Button variant="destructive" onClick={() => showIssued(null)}>{t(($) => $.guests[channel].guest_code_discard)}</Button>
              </>
            ) : (
              <Button variant="outline" onClick={requestCloseCode}>{t(($) => $.guests[channel].guest_code_done)}</Button>
            )}
          </DialogFooter>
        </DialogContent>
      </Dialog>
      <AlertDialog open={revoke !== null} onOpenChange={(open) => { if (!open && !pending) setRevoke(null); }}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{t(($) => $.guests[channel].guest_revoke_title)}</AlertDialogTitle>
            <AlertDialogDescription>{t(($) => $.guests[channel].guest_revoke_warning, { alias: revoke?.alias ?? "" })}</AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel disabled={pending}>{tc(($) => $.cancel)}</AlertDialogCancel>
            <AlertDialogAction disabled={pending} onClick={(event) => { event.preventDefault(); void confirmRevoke(); }}>
              {t(($) => $.guests[channel].guest_revoke)}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
