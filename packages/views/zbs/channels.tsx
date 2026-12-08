import { useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import { zaloInstallationsOptions } from "@multica/core/zbs";
import { useT } from "../i18n";
import type { ChannelEntry } from "../settings/components/channels-tab";
import { ZaloMark } from "./zalo-mark";
import { ZaloTab } from "./zalo-tab";

export const ZBS_CHANNEL_INTEGRATIONS = ["zalo"] as const;
export type ZbsChannelIntegration = (typeof ZBS_CHANNEL_INTEGRATIONS)[number];

export function isZbsChannelIntegration(value: string | null): value is ZbsChannelIntegration {
  return (ZBS_CHANNEL_INTEGRATIONS as readonly string[]).includes(value ?? "");
}

/** Fork channel entries appended to the Channels page directory. */
export function useZbsChannelEntries(
  wsId: string,
  canView: boolean,
  hasActiveInstallation: (listing: { installations?: { status: string }[] }) => boolean,
): ChannelEntry[] {
  const { t } = useT("zbs");
  const zalo = useQuery({ ...zaloInstallationsOptions(wsId), enabled: canView, select: hasActiveInstallation });
  return [
    {
      id: "zalo",
      label: t(($) => $.zalo.section_title),
      description: t(($) => $.zalo.page_description),
      content: <ZaloTab />,
      state: zalo,
    },
  ];
}

export function useZbsSettingsSearchEntries() {
  const { t } = useT("zbs");
  return useMemo(
    () =>
      ZBS_CHANNEL_INTEGRATIONS.map((channel) => ({
        tab: "channels" as const,
        integration: channel,
        title: t(($) => $.zalo.section_title),
        description: t(($) => $.zalo.page_description),
      })),
    [t],
  );
}

export function ZbsChannelIcon({ channel }: { channel: string }) {
  return channel === "zalo" ? <ZaloMark className="h-4 w-4" /> : null;
}

export function useZbsIntegrationsConfigured(wsId: string): boolean {
  const { data } = useQuery({ ...zaloInstallationsOptions(wsId), enabled: !!wsId });
  return data?.configured === true;
}
