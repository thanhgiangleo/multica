"use client";

import { useEffect, useState, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import { agentListOptions } from "@multica/core/workspace/queries";
import { useWorkspacePaths } from "@multica/core/paths";
import { Button } from "@multica/ui/components/ui/button";
import { ActorAvatar } from "../../common/actor-avatar";
import { AppLink, useNavigation } from "../../navigation";
import { useT } from "../../i18n";
import { ChannelConnectDialog } from "./channel-connect-dialog";
import { ChannelDisconnectDialog } from "./channel-disconnect-dialog";
import { IntegrationChannelIcon } from "./integration-channel-icon";
import {
  SETTINGS_ANCHOR_ATTR,
  SettingsCard,
  SettingsSection,
  SettingsTab,
} from "./settings-layout";
import { useZbsChannelEntries, type ZbsChannelIntegration } from "../../zbs/channels"; // zbs
import {
  CHANNEL_INTEGRATIONS,
  type ChannelIntegration,
  settingsHref,
} from "./settings-navigation";
import {
  useMessagingChannels,
  type ChannelConnection,
} from "./use-messaging-channels";

interface ConnectionState {
  data?: boolean;
  isPending: boolean;
  isError: boolean;
}

export interface ChannelEntry {
  id: ChannelIntegration | ZbsChannelIntegration;
  label: string;
  description: string;
  content: ReactNode;
  state: ConnectionState;
}

const hasActiveInstallation = (data: {
  installations?: { status: string }[];
}) => data.installations?.some((inst) => inst.status === "active") ?? false;

export function ChannelsTab() {
  const { t } = useT("settings");
  const navigation = useNavigation();
  const paths = useWorkspacePaths();
  const { wsId, queries, connections, isAdmin, available } =
    useMessagingChannels();
  const agentsQuery = useQuery(agentListOptions(wsId));
  const agents = agentsQuery.data ?? [];
  const zbsEntries = useZbsChannelEntries(wsId, !!wsId, hasActiveInstallation); // zbs
  const [connecting, setConnecting] = useState<ChannelIntegration | null>(null);
  const [disconnecting, setDisconnecting] = useState<ChannelConnection | null>(
    null,
  );
  const legacyDetail = navigation.searchParams.get("integration");
  useEffect(() => {
    if (legacyDetail)
      navigation.replace(
        settingsHref(navigation.pathname, navigation.searchParams, "channels"),
      );
  }, [legacyDetail, navigation]);

  return (
    <SettingsTab title={t(($) => $.page.tabs.channels)} scope="workspace">
      <SettingsCard>
        {CHANNEL_INTEGRATIONS.filter(
          (id) =>
            isAdmin ||
            queries[id].data?.configured ||
            queries[id].isPending ||
            queries[id].isError,
        ).map((id) => {
          const channelId = id;
          const query = queries[channelId];
          const orphaned =
            isAdmin && agentsQuery.isSuccess
              ? connections.filter(
                  (entry) =>
                    entry.channel === channelId &&
                    !agents.some(
                      (agent) => agent.id === entry.installation.agent_id,
                    ),
                )
              : [];
          const connectedAgents = agents.filter((agent) =>
            connections.some(
              (entry) =>
                entry.channel === channelId &&
                entry.installation.agent_id === agent.id,
            ),
          );
          return (
            <div
              key={id}
              {...{ [SETTINGS_ANCHOR_ATTR]: id }}
              className="flex flex-wrap items-center gap-3 px-4 py-4 scroll-mt-6 transition-colors duration-700 data-[flash=true]:bg-surface-selected"
            >
              <IntegrationChannelIcon channel={id} />
              <span className="w-24 shrink-0 text-body font-medium">
                {t(($) => $[channelId].section_title)}
              </span>
              <div className="flex min-w-0 flex-1 flex-wrap items-center gap-2">
                {query.isError || agentsQuery.isError ? (
                  <span
                    role="alert"
                    className="text-caption text-muted-foreground"
                  >
                    {t(($) => $.integrations.status_unknown)}
                  </span>
                ) : query.isPending || agentsQuery.isPending ? (
                  <span className="text-caption text-muted-foreground">
                    {t(($) => $.integrations.status_loading)}
                  </span>
                ) : connectedAgents.length || orphaned.length ? (
                  connectedAgents.map((agent) => (
                    <AppLink
                      key={agent.id}
                      href={`${paths.agentDetail(agent.id)}?view=channels`}
                      className="flex min-w-0 items-center gap-1.5 rounded-md px-1 py-0.5 text-caption hover:bg-surface-hover focus-visible:outline-2 focus-visible:outline-ring"
                    >
                      <ActorAvatar
                        actorType="agent"
                        actorId={agent.id}
                        size="xs"
                        profileLink={false}
                      />
                      <span className="max-w-32 truncate">{agent.name}</span>
                    </AppLink>
                  ))
                ) : (
                  <span className="text-caption text-muted-foreground">
                    {t(($) => $.integrations.status_not_connected)}
                  </span>
                )}
                {orphaned.map((entry) => (
                  <span
                    key={entry.installation.id}
                    className="inline-flex items-center gap-2 text-caption text-muted-foreground"
                  >
                    {t(($) => $.channels.agent_unavailable)}
                    <Button
                      size="xs"
                      variant="ghost"
                      onClick={() => setDisconnecting(entry)}
                    >
                      {t(($) => $.channels.disconnect)}
                    </Button>
                  </span>
                ))}
                {!query.isPending &&
                !query.isError &&
                !query.data?.configured &&
                isAdmin ? (
                  <span className="text-caption text-muted-foreground">
                    {t(($) => $.channels.unavailable)}
                  </span>
                ) : null}
              </div>
              {query.isError ? (
                <Button
                  size="xs"
                  variant="outline"
                  onClick={() => void query.refetch()}
                >
                  {t(($) => $.lark.install_retry)}
                </Button>
              ) : isAdmin && available(id) ? (
                <Button
                  size="sm"
                  variant="outline"
                  disabled={
                    !agents.some(
                      (agent) =>
                        !agent.archived_at &&
                        !connectedAgents.some(
                          (connected) => connected.id === agent.id,
                        ),
                    )
                  }
                  onClick={() => setConnecting(channelId)}
                >
                  {t(($) => $.channels.connect)}
                </Button>
              ) : null}
            </div>
          );
        })}
        {zbsEntries.map((entry) => (
          <div key={entry.id} className="flex flex-wrap items-center gap-3 px-4 py-4">
            <IntegrationChannelIcon channel={entry.id} />
            <div className="min-w-0 flex-1">
              <div className="text-body font-medium">{entry.label}</div>
              <div className="text-caption text-muted-foreground">{entry.description}</div>
            </div>
            {entry.state.isError ? (
              <span role="status" className="text-caption text-muted-foreground">{t(($) => $.integrations.status_unknown)}</span>
            ) : entry.state.isPending ? (
              <span className="text-caption text-muted-foreground">{t(($) => $.integrations.status_loading)}</span>
            ) : entry.state.data ? (
              <span className="text-caption">{t(($) => $.integrations.status_connected)}</span>
            ) : (
              <span className="text-caption text-muted-foreground">{t(($) => $.integrations.status_not_connected)}</span>
            )}
            {entry.state.data && <div className="basis-full">{entry.content}</div>}
          </div>
        ))}
      </SettingsCard>
      <SettingsSection title={t(($) => $.channels.permissions_title)}>
        <SettingsCard>
          <div className="flex flex-wrap justify-between gap-2 px-4 py-3 text-caption">
            <span>
              {t(($) => $.lark.section_title)},{" "}
              {t(($) => $.slack.section_title)},{" "}
              {t(($) => $.dingtalk.section_title)}
            </span>
            <span className="text-muted-foreground">
              {t(($) => $.channels.owner_or_admin)}
            </span>
          </div>
          <div className="flex flex-wrap justify-between gap-2 px-4 py-3 text-caption">
            <span>
              {t(($) => $.wecom.section_title)},{" "}
              {t(($) => $.telegram.section_title)},{" "}
              {t(($) => $.weixin.section_title)}
            </span>
            <span className="text-muted-foreground">
              {t(($) => $.channels.admin_only)}
            </span>
          </div>
        </SettingsCard>
      </SettingsSection>
      <ChannelConnectDialog
        key={connecting ?? "closed"}
        agents={agents}
        initialChannel={connecting ?? undefined}
        open={connecting !== null}
        onOpenChange={(open) => {
          if (!open) setConnecting(null);
        }}
      />
      {disconnecting ? (
        <ChannelDisconnectDialog
          connection={disconnecting}
          open
          onOpenChange={(open) => {
            if (!open) setDisconnecting(null);
          }}
        />
      ) : null}
    </SettingsTab>
  );
}
