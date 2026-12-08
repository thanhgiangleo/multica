"use client";

import { useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import { ChevronRight, ExternalLink, Trash2 } from "@multica/ui/icons";
import { ZaloMark } from "./zalo-mark";
import { cn } from "@multica/ui/lib/utils";
import { Button } from "@multica/ui/components/ui/button";
import { Card, CardContent } from "@multica/ui/components/ui/card";
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@multica/ui/components/ui/dialog";
import { Input } from "@multica/ui/components/ui/input";
import { Label } from "@multica/ui/components/ui/label";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@multica/ui/components/ui/alert-dialog";
import { useAuthStore } from "@multica/core/auth";
import { useWorkspaceId } from "@multica/core/hooks";
import { memberListOptions } from "@multica/core/workspace/queries";
import { useActorName } from "@multica/core/workspace/hooks";
import { clientErrorMessage } from "@multica/core/api";
import { docsLocalePrefix } from "../common/docs-locale";
import { zaloInstallationsOptions, zaloKeys, zbsApi, type ZaloInstallation } from "@multica/core/zbs";
import { ActorAvatar } from "../common/actor-avatar";
import { openExternal } from "../platform";
import { useLocale, useT } from "../i18n";

// ZaloTab is the workspace settings panel for Zalo bot installations,
// mirroring SlackTab: listing is member-visible; the disconnect action is
// admin-only (backend-enforced; the UI hides the button to match). Adding a
// new installation flows through the Agent detail page — the install path is
// per-agent (one bot per agent, the (workspace_id, agent_id, channel_type)
// UNIQUE in channel_installation).
export function ZaloTab() {
  const { t, i18n } = useT("zbs");
  const wsId = useWorkspaceId();
  const qc = useQueryClient();
  const user = useAuthStore((s) => s.user);

  const { data: members = [] } = useQuery(memberListOptions(wsId));
  const currentMember = members.find((m) => m.user_id === user?.id) ?? null;
  const canManage =
    currentMember?.role === "owner" || currentMember?.role === "admin";

  const { data, isLoading, isError } = useQuery({
    ...zaloInstallationsOptions(wsId),
    enabled: !!wsId,
  });
  const installations = data?.installations ?? [];
  const configured = data?.configured === true;

  const [disconnectTarget, setDisconnectTarget] = useState<string | null>(null);
  const [disconnecting, setDisconnecting] = useState(false);

  async function handleDisconnect() {
    if (!disconnectTarget || disconnecting) return;
    setDisconnecting(true);
    try {
      // Await the server before touching cache/UI (repo rule: no optimistic
      // removal on flows that confirm/destroy).
      await zbsApi.deleteZaloInstallation(wsId, disconnectTarget);
      await qc.invalidateQueries({ queryKey: zaloKeys.installations(wsId) });
      toast.success(t(($) => $.zalo.toast_disconnected));
      setDisconnectTarget(null);
    } catch (error) {
      toast.error(clientErrorMessage(error) ?? t(($) => $.zalo.toast_disconnect_failed));
    } finally {
      setDisconnecting(false);
    }
  }

  return (
    <div className="space-y-8">
      {isError ? (
        <Card>
          <CardContent>
            <p className="text-body text-muted-foreground">
              {t(($) => $.zalo.load_failed)}
            </p>
          </CardContent>
        </Card>
      ) : isLoading ? (
        <Card>
          <CardContent>
            <p className="text-body text-muted-foreground">{t(($) => $.zalo.loading)}</p>
          </CardContent>
        </Card>
      ) : !configured ? (
        <Card>
          <CardContent className="space-y-2">
            <p className="text-body font-medium">{t(($) => $.zalo.not_enabled_title)}</p>
            <p className="text-caption text-muted-foreground">
              {t(($) => $.zalo.not_enabled_description_prefix)}{" "}
              <code className="rounded-xs bg-muted px-1 py-0.5 text-micro">
                MULTICA_ZALO_SECRET_KEY
              </code>{" "}
              {t(($) => $.zalo.not_enabled_description_suffix)}{" "}
              {t(($) => $.zalo.not_enabled_self_host_hint)}{" "}
              <button type="button" className="text-primary underline-offset-2 hover:underline" onClick={() => openExternal(zaloDocsUrl(i18n.language))}>
                {t(($) => $.zalo.connect_docs_link)}
              </button>
            </p>
          </CardContent>
        </Card>
      ) : (
        <section className="space-y-3">
          <h2 className="text-body font-semibold">{t(($) => $.zalo.connected_bots)}</h2>
          {installations.length === 0 ? (
            <Card>
              <CardContent className="space-y-2">
                <p className="text-body font-medium">{t(($) => $.zalo.empty_title)}</p>
                <p className="text-caption text-muted-foreground">
                  {t(($) => $.zalo.empty_description_prefix)}{" "}
                  <strong>{t(($) => $.zalo.empty_description_cta)}</strong>{" "}
                  {t(($) => $.zalo.empty_description_suffix)}
                </p>
              </CardContent>
            </Card>
          ) : (
            <Card>
              <CardContent className="divide-y">
                {installations.map((inst) => (
                  <InstallationRow
                    key={inst.id}
                    installation={inst}
                    canManage={canManage}
                    onDisconnect={() => setDisconnectTarget(inst.id)}
                  />
                ))}
              </CardContent>
            </Card>
          )}
        </section>
      )}

      <AlertDialog
        open={!!disconnectTarget}
        onOpenChange={(v) => {
          if (!v && !disconnecting) setDisconnectTarget(null);
        }}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t(($) => $.zalo.disconnect_confirm_title)}
            </AlertDialogTitle>
            <AlertDialogDescription>
              {t(($) => $.zalo.disconnect_confirm_description)}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel disabled={disconnecting}>
              {t(($) => $.zalo.disconnect_confirm_cancel)}
            </AlertDialogCancel>
            <AlertDialogAction onClick={handleDisconnect} disabled={disconnecting}>
              {disconnecting
                ? t(($) => $.zalo.disconnecting)
                : t(($) => $.zalo.disconnect)}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}

function InstallationRow({
  installation,
  canManage,
  onDisconnect,
}: {
  installation: ZaloInstallation;
  canManage: boolean;
  onDisconnect: () => void;
}) {
  const { t } = useT("zbs");
  const locale = useLocale();
  const { getAgentName } = useActorName();
  const isActive = installation.status === "active";
  const agentName = getAgentName(installation.agent_id);
  const installedAt = parseInstalledAt(installation.installed_at);
  return (
    <div className="flex items-start justify-between gap-4 py-3 first:pt-0 last:pb-0">
      <div className="flex items-start gap-3">
        <ActorAvatar
          actorType="agent"
          actorId={installation.agent_id}
          size="lg"
          enableHoverCard
          profileLink
        />
        <div className="space-y-1">
          <p className="text-body font-medium">
            {agentName}
            {installation.bot_name ? (
              <span className="ml-2 text-caption text-muted-foreground">
                {installation.bot_name}
              </span>
            ) : null}
            {!isActive && (
              <span className="ml-2 rounded-xs bg-muted px-1.5 py-0.5 text-micro text-muted-foreground">
                {t(($) => $.zalo.revoked_badge)}
              </span>
            )}
          </p>
          {installedAt && (
            <p className="text-micro text-muted-foreground">
              {t(($) => $.zalo.installed_at_label, {
                when: installedAt.toLocaleString(locale),
              })}
            </p>
          )}
        </div>
      </div>
      {canManage && isActive && (
        <Button variant="outline" size="sm" onClick={onDisconnect}>
          <Trash2 className="h-3 w-3" />
          {t(($) => $.zalo.disconnect)}
        </Button>
      )}
    </div>
  );
}

// ZALO_BOT_PLATFORM_URL is where admins create and manage Zalo bots.
const ZALO_BOT_PLATFORM_URL = "https://bot.zaloplatforms.com";

function zaloDocsUrl(language: string): string {
  return `https://multica.ai/docs${docsLocalePrefix(language)}/zalo-bot-integration`;
}

function parseInstalledAt(value: string | null | undefined): Date | null {
  if (!value) return null;
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
}

// ZaloAgentBindButton is the per-agent CTA on the agent detail page.
// Zalo uses the paste-a-token model: the admin creates a bot with
// Zalo Bot Platform and pastes its token; the backend validates it before
// persisting. Visibility mirrors SlackAgentBindButton (owner/admin only).
export function ZaloAgentBindButton({
  agentId,
  agentName,
  className,
  onShowConnectedDetails,
}: {
  agentId: string;
  agentName?: string;
  className?: string;
  /** Compact read-only connected row that invokes this instead of the full
   * badge — the agent inspector passes a "jump to the Integrations tab"
   * handler so management actions live in one place. */
  onShowConnectedDetails?: () => void;
}) {
  const { t, i18n } = useT("zbs");
  const wsId = useWorkspaceId();
  const qc = useQueryClient();
  const user = useAuthStore((s) => s.user);

  const [dialogOpen, setDialogOpen] = useState(false);
  const [botToken, setBotToken] = useState("");
  const [submitting, setSubmitting] = useState(false);

  const { data: listing } = useQuery({
    ...zaloInstallationsOptions(wsId),
    enabled: !!wsId,
  });
  const installSupported = listing?.install_supported === true;

  const { data: members = [] } = useQuery({
    ...memberListOptions(wsId),
    enabled: !!wsId,
  });
  const currentMember = members.find((m) => m.user_id === user?.id) ?? null;
  const canManage =
    currentMember?.role === "owner" || currentMember?.role === "admin";

  if (!canManage) return null;

  const existing = listing?.installations.find(
    (inst) => inst.agent_id === agentId && inst.status === "active",
  );
  if (existing) {
    return onShowConnectedDetails ? (
      <ZaloAgentBotStatusRow
        onClick={onShowConnectedDetails}
        className={className}
      />
    ) : (
      <ZaloAgentBotConnectedBadge installation={existing} className={className} />
    );
  }

  if (!installSupported) return null;

  function closeDialog() {
    if (submitting) return;
    setDialogOpen(false);
    setBotToken("");
  }

  async function handleSubmit() {
    const bot_token = botToken.trim();
    if (submitting || !agentId || !bot_token) return;
    setSubmitting(true);
    try {
      const installation = await zbsApi.registerZaloBot(wsId, agentId, { bot_token });
      if (!installation.id || installation.status !== "active") {
        throw new Error("invalid installation");
      }
      // The zalo_installation realtime event also refreshes this list, but
      // invalidate explicitly so the connected badge appears immediately.
      await qc.invalidateQueries({ queryKey: zaloKeys.installations(wsId) });
      toast.success(t(($) => $.zalo.connect_success_toast));
      setDialogOpen(false);
      setBotToken("");
    } catch (error) {
      toast.error(clientErrorMessage(error) ?? t(($) => $.zalo.connect_failed_toast));
    } finally {
      setSubmitting(false);
    }
  }

  const canSubmit = botToken.trim() !== "" && !submitting;

  return (
    <div
      className={cn("flex flex-wrap items-center gap-2", className)}
      data-testid="zalo-agent-bind-buttons"
    >
      <Button
        variant="outline"
        size="sm"
        onClick={() => setDialogOpen(true)}
        disabled={!agentId}
        title={
          agentName
            ? t(($) => $.zalo.bind_button_title, { agent: agentName })
            : undefined
        }
        data-testid="zalo-agent-connect"
      >
        <ZaloMark className="h-3 w-3" />
        {t(($) => $.zalo.bind_button)}
      </Button>

      <Dialog
        open={dialogOpen}
        onOpenChange={(v) => (v ? setDialogOpen(true) : closeDialog())}
      >
        <DialogContent className="sm:max-w-lg" data-testid="zalo-connect-dialog">
          <DialogHeader>
            <DialogTitle>{t(($) => $.zalo.connect_dialog_title)}</DialogTitle>
          </DialogHeader>

          <p className="text-caption text-muted-foreground">
            {t(($) => $.zalo.connect_dialog_description)}
          </p>

          <button
            type="button"
            onClick={() => openExternal(zaloDocsUrl(i18n.language))}
            className="inline-flex w-fit items-center gap-2 text-body font-medium text-primary underline-offset-2 hover:underline"
            data-testid="zalo-docs-link"
          >
            <ExternalLink className="h-4 w-4" />
            {t(($) => $.zalo.connect_docs_link)}
          </button>

          <div className="space-y-1.5">
            <Label htmlFor="zalo-bot-token">
              {t(($) => $.zalo.bot_token_label)}
            </Label>
            <Input
              id="zalo-bot-token"
              data-testid="zalo-bot-token"
              type="password"
              value={botToken}
              onChange={(e) => setBotToken(e.target.value)}
              autoComplete="off"
              spellCheck={false}
              disabled={submitting}
            />
          </div>

          <DialogFooter>
            <Button
              variant="outline"
              size="sm"
              onClick={closeDialog}
              disabled={submitting}
            >
              {t(($) => $.zalo.connect_cancel)}
            </Button>
            <Button
              size="sm"
              onClick={handleSubmit}
              disabled={!canSubmit}
              data-testid="zalo-connect-submit"
            >
              {submitting
                ? t(($) => $.zalo.connect_submitting)
                : t(($) => $.zalo.connect_submit)}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}

// ZaloAgentBotStatusRow is the compact, read-only connected affordance the
// agent inspector renders; it deep-links into the Integrations tab.
function ZaloAgentBotStatusRow({
  onClick,
  className,
}: {
  onClick: () => void;
  className?: string;
}) {
  const { t } = useT("zbs");
  return (
    <button
      type="button"
      onClick={onClick}
      className={cn(
        "flex w-full items-center gap-2 rounded-md px-2 py-1.5 text-left text-caption text-muted-foreground transition-colors hover:bg-muted focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring/50",
        className,
      )}
      data-testid="zalo-agent-bot-status"
    >
      <span className="inline-block h-1.5 w-1.5 shrink-0 rounded-full bg-emerald-500" />
      <span className="truncate">{t(($) => $.zalo.agent_bot_connected_label)}</span>
      <ChevronRight className="ml-auto h-3.5 w-3.5 shrink-0" />
    </button>
  );
}

// ZaloAgentBotConnectedBadge shows connected status, disconnect, and a
// link to Zalo Bot Platform for bot management.
function ZaloAgentBotConnectedBadge({
  installation,
  className,
}: {
  installation: ZaloInstallation;
  className?: string;
}) {
  const { t } = useT("zbs");
  const wsId = useWorkspaceId();
  const qc = useQueryClient();

  const [confirmOpen, setConfirmOpen] = useState(false);
  const [disconnecting, setDisconnecting] = useState(false);

  async function handleDisconnect() {
    if (disconnecting) return;
    setDisconnecting(true);
    try {
      await zbsApi.deleteZaloInstallation(wsId, installation.id);
      await qc.invalidateQueries({ queryKey: zaloKeys.installations(wsId) });
      toast.success(t(($) => $.zalo.toast_disconnected));
      setConfirmOpen(false);
    } catch (error) {
      toast.error(clientErrorMessage(error) ?? t(($) => $.zalo.toast_disconnect_failed));
    } finally {
      setDisconnecting(false);
    }
  }

  return (
    <div
      className={cn("space-y-2", className)}
      data-testid="zalo-agent-bot-connected"
    >
      <div className="flex items-center justify-between gap-3">
        <span className="inline-flex min-w-0 items-center gap-2 text-caption text-muted-foreground">
          <span className="inline-block h-1.5 w-1.5 shrink-0 rounded-full bg-emerald-500" />
          <span className="truncate">
            {t(($) => $.zalo.agent_bot_connected_label)}
            {installation.bot_name ? ` · ${installation.bot_name}` : ""}
          </span>
        </span>
        <Button
          variant="destructive"
          size="sm"
          onClick={() => setConfirmOpen(true)}
          disabled={disconnecting}
          title={t(($) => $.zalo.agent_bot_disconnect_tooltip)}
          aria-label={t(($) => $.zalo.disconnect)}
          data-testid="zalo-agent-bot-disconnect"
        >
          <Trash2 className="h-3 w-3" />
          {disconnecting
            ? t(($) => $.zalo.disconnecting)
            : t(($) => $.zalo.disconnect)}
        </Button>
      </div>

      {installation.bot_name && (
        <button
          type="button"
          onClick={() => openExternal(ZALO_BOT_PLATFORM_URL)}
          className="inline-flex items-center gap-1 text-caption text-muted-foreground underline-offset-2 transition-colors hover:text-foreground hover:underline"
          title={t(($) => $.zalo.agent_bot_manage_tooltip)}
        >
          <ExternalLink className="h-3 w-3" />
          {t(($) => $.zalo.agent_bot_manage_link)}
        </button>
      )}

      <AlertDialog
        open={confirmOpen}
        onOpenChange={(v) => {
          if (!v && !disconnecting) setConfirmOpen(false);
        }}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t(($) => $.zalo.disconnect_confirm_title)}
            </AlertDialogTitle>
            <AlertDialogDescription>
              {t(($) => $.zalo.disconnect_confirm_description)}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel disabled={disconnecting}>
              {t(($) => $.zalo.disconnect_confirm_cancel)}
            </AlertDialogCancel>
            <AlertDialogAction onClick={handleDisconnect} disabled={disconnecting}>
              {disconnecting
                ? t(($) => $.zalo.disconnecting)
                : t(($) => $.zalo.disconnect)}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
