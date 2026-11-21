"use client";

import { useQuery } from "@tanstack/react-query";
import {
  telegramGuestInvitesOptions,
  telegramGuestsOptions,
  useCreateTelegramGuestInvite,
  useRevokeTelegramGuest,
  useRevokeTelegramGuestInvite,
  type TelegramGuest,
  type TelegramGuestInvite,
  type TelegramGuestInviteIssued,
} from "@multica/core/zbs";
import { useWorkspaceId } from "@multica/core/hooks";
import { useT } from "../i18n";
import { ChannelGuests, type ChannelGuestsAdapter } from "./channel-guests";

function useTelegramGuestInvites(wsId: string, installationId: string) {
  return useQuery(telegramGuestInvitesOptions(wsId, installationId));
}

function useTelegramGuestList(wsId: string, installationId: string) {
  return useQuery(telegramGuestsOptions(wsId, installationId));
}

const telegramGuestsAdapter: ChannelGuestsAdapter<TelegramGuestInvite, TelegramGuest, TelegramGuestInviteIssued> = {
  channel: "telegram",
  useInvites: useTelegramGuestInvites,
  useGuests: useTelegramGuestList,
  useCreateInvite: useCreateTelegramGuestInvite,
  useRevokeInvite: useRevokeTelegramGuestInvite,
  useRevokeGuest: useRevokeTelegramGuest,
  isIssuedUsable: (issued) => !!issued.code && !!issued.deep_link && !!issued.invite?.id,
  guestDetail: (guest) => guest.telegram_display_name,
};

export function TelegramGuests({ installationId, guestsAllowed }: { installationId: string; guestsAllowed: boolean }) {
  const { t } = useT("zbs");
  const wsId = useWorkspaceId();
  return (
    <ChannelGuests
      key={`${wsId}:${installationId}`}
      wsId={wsId}
      installationId={installationId}
      guestsAllowed={guestsAllowed}
      adapter={telegramGuestsAdapter}
      copyActions={(issued) => [
        { label: t(($) => $.guests.telegram.guest_copy_link), value: issued.deep_link },
        { label: t(($) => $.guests.telegram.guest_copy), value: issued.code },
      ]}
    />
  );
}
