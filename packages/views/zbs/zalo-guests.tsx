"use client";

import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { toast } from "sonner";
import { Button } from "@multica/ui/components/ui/button";
import { Input } from "@multica/ui/components/ui/input";
import { Label } from "@multica/ui/components/ui/label";
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from "@multica/ui/components/ui/tooltip";
import { Info } from "@multica/ui/icons";
import {
  useCreateZaloGuestInvite,
  useRevokeZaloGuest,
  useRevokeZaloGuestInvite,
  useSetZaloShareLink,
  zaloGuestInvitesOptions,
  zaloGuestsOptions,
  type ZaloGuest,
  type ZaloGuestInvite,
  type ZaloGuestInviteIssued,
} from "@multica/core/zbs";
import { useWorkspaceId } from "@multica/core/hooks";
import { useT } from "../i18n";
import { ChannelGuests, type ChannelGuestsAdapter } from "./channel-guests";

function useZaloGuestInvites(wsId: string, installationId: string) {
  return useQuery(zaloGuestInvitesOptions(wsId, installationId));
}

function useZaloGuestList(wsId: string, installationId: string) {
  return useQuery(zaloGuestsOptions(wsId, installationId));
}

const zaloGuestsAdapter: ChannelGuestsAdapter<ZaloGuestInvite, ZaloGuest, ZaloGuestInviteIssued> = {
  channel: "zalo",
  useInvites: useZaloGuestInvites,
  useGuests: useZaloGuestList,
  useCreateInvite: useCreateZaloGuestInvite,
  useRevokeInvite: useRevokeZaloGuestInvite,
  useRevokeGuest: useRevokeZaloGuest,
  isIssuedUsable: (issued) => !!issued.code && !!issued.invite?.id,
  guestDetail: (guest) => guest.zalo_display_name,
};

/** The bot's chat link cannot be derived from its token, so the owner pastes it
 * once. Remounted (via `key`) when the saved value changes so the draft always
 * starts from what the server stored, including its canonical form. */
function ShareLinkField({ wsId, installationId, shareLink }: { wsId: string; installationId: string; shareLink: string }) {
  const { t } = useT("zbs");
  const save = useSetZaloShareLink(wsId, installationId);
  const [draft, setDraft] = useState(shareLink);
  const inputId = `zalo-share-link-${installationId}`;
  const trimmed = draft.trim();

  async function submit() {
    try {
      await save.mutateAsync(trimmed);
      toast.success(t(($) => $.guests.zalo.guest_link_saved));
    } catch (error) {
      toast.error(error instanceof Error && error.message ? error.message : t(($) => $.guests.zalo.guest_link_failed));
    }
  }

  return (
    <div className="space-y-1">
      <div className="flex items-center gap-1">
        <Label htmlFor={inputId}>{t(($) => $.guests.zalo.guest_link_label)}</Label>
        <TooltipProvider delay={0}>
          <Tooltip>
            <TooltipTrigger
              render={
                <button
                  type="button"
                  aria-label={t(($) => $.guests.zalo.guest_link_help_label)}
                  className="cursor-help rounded-sm text-muted-foreground hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  <Info className="size-3.5" />
                </button>
              }
            />
            <TooltipContent side="top" className="max-w-72 whitespace-normal">
              {t(($) => $.guests.zalo.guest_link_hint)}
            </TooltipContent>
          </Tooltip>
        </TooltipProvider>
      </div>
      <div className="flex gap-2">
        <Input
          id={inputId}
          className="flex-1"
          value={draft}
          placeholder={t(($) => $.guests.zalo.guest_link_placeholder)}
          onChange={(event) => setDraft(event.target.value)}
        />
        <Button disabled={trimmed === shareLink || save.isPending} onClick={() => void submit()}>
          {t(($) => $.guests.zalo.guest_link_save)}
        </Button>
      </div>
    </div>
  );
}

export function ZaloGuests({ installationId, guestsAllowed, shareLink = "" }: { installationId: string; guestsAllowed: boolean; shareLink?: string }) {
  const { t } = useT("zbs");
  const wsId = useWorkspaceId();
  return (
    <ChannelGuests
      key={`${wsId}:${installationId}`}
      wsId={wsId}
      installationId={installationId}
      guestsAllowed={guestsAllowed}
      adapter={zaloGuestsAdapter}
      settings={<ShareLinkField key={shareLink} wsId={wsId} installationId={installationId} shareLink={shareLink} />}
      codeInstruction={t(($) => shareLink ? $.guests.zalo.guest_pair_instruction_with_link : $.guests.zalo.guest_pair_instruction)}
      copyActions={(issued) => [
        // Zalo has no deep-link payload: the guest opens the bot (link) and sends
        // the command in a direct chat, so the invitation carries both.
        {
          label: t(($) => $.guests.zalo.guest_copy_invitation),
          value: shareLink
            ? t(($) => $.guests.zalo.guest_invitation_with_link, { link: shareLink, code: issued.code })
            : t(($) => $.guests.zalo.guest_invitation_without_link, { code: issued.code }),
        },
        { label: t(($) => $.guests.zalo.guest_copy_command), value: `/pair ${issued.code}` },
        ...(shareLink ? [{ label: t(($) => $.guests.zalo.guest_copy_link), value: shareLink }] : []),
      ]}
    />
  );
}
