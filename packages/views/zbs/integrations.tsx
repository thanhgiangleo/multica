import { useQuery } from "@tanstack/react-query";
import type { Agent } from "@multica/core/types";
import { useWorkspaceId } from "@multica/core/hooks";
import { agentAllowsGuests, zaloInstallationsOptions } from "@multica/core/zbs";
import { useT } from "../i18n";
import { TelegramGuests } from "./telegram-guests";
import { ZaloGuests } from "./zalo-guests";
import { ZaloAgentBindButton } from "./zalo-tab";
import { ZaloMark } from "./zalo-mark";

/**
 * Guest access under the agent's Telegram section. Only the agent owner manages
 * guests; guests follow the agent invocation policy, so issuing is refused
 * unless the agent is shared with the whole workspace.
 */
export function ZbsTelegramInstallationFooter({
  agent,
  installationId,
  isAgentOwner,
}: {
  agent: Agent;
  installationId: string | undefined;
  isAgentOwner: boolean;
}) {
  if (!isAgentOwner || !installationId) return null;
  return <TelegramGuests installationId={installationId} guestsAllowed={agentAllowsGuests(agent)} />;
}

/** The Zalo section of the agent Integrations tab. */
export function ZbsAgentIntegrationSections({
  agent,
  isAgentOwner,
  canManage,
}: {
  agent: Agent;
  isAgentOwner: boolean;
  canManage: boolean;
}) {
  const { t } = useT("agents");
  const { t: tz } = useT("zbs");
  const wsId = useWorkspaceId();
  const { data: zaloListing } = useQuery({ ...zaloInstallationsOptions(wsId), enabled: !!wsId });
  const zaloConfigured = zaloListing?.configured === true;
  const zaloInstallSupported = zaloListing?.install_supported === true;
  const zaloInstallation = zaloListing?.installations.find(
    (inst) => inst.agent_id === agent.id && inst.status === "active",
  );
  const zaloHasActiveInstall = !!zaloInstallation;

  return (
    <section className="rounded-lg border">
      <div className="flex items-start gap-3 p-4">
        <span className="flex h-9 w-9 shrink-0 items-center justify-center rounded-md border bg-muted/40 text-muted-foreground">
          <ZaloMark className="h-4 w-4" />
        </span>
        <div className="min-w-0 flex-1 space-y-1">
          <h3 className="text-body font-medium">{tz(($) => $.zalo.section_title)}</h3>
          <p className="text-caption leading-relaxed text-muted-foreground">
            {tz(($) => $.zalo.page_description)}
          </p>
        </div>
      </div>
      <div className="border-t px-4 py-3">
        {!canManage ? (
          <p className="text-caption text-muted-foreground">
            {t(($) => $.tab_body.integrations.members_note)}
          </p>
        ) : !zaloConfigured ? (
          <p className="text-caption text-muted-foreground">
            {tz(($) => $.zalo.not_enabled_title)}
          </p>
        ) : !zaloInstallSupported && !zaloHasActiveInstall ? (
          <div className="space-y-1">
            <p className="text-caption font-medium">{tz(($) => $.zalo.preview_title)}</p>
            <p className="text-caption text-muted-foreground">
              {tz(($) => $.zalo.preview_description)}
            </p>
          </div>
        ) : (
          <ZaloAgentBindButton agentId={agent.id} agentName={agent.name} />
        )}
      </div>
      {isAgentOwner && zaloInstallation && (
        <ZaloGuests installationId={zaloInstallation.id} guestsAllowed={agentAllowsGuests(agent)} shareLink={zaloInstallation.share_link ?? ""} />
      )}
    </section>
  );
}
