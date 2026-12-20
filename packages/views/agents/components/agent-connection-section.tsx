"use client";

import * as React from "react";
import {
  CircleCheck,
  CircleDashed,
  XCircle,
  Loader2,
  PlugZap,
  RotateCw,
} from "@multica/ui/icons";
import { Button } from "@multica/ui/components/ui/button";
import { api } from "@multica/core/api";
import type {
  AgentConnection,
  AgentConnectionAction,
  AgentConnectionStep,
  AgentRuntime,
} from "@multica/core/types";
import {
  SettingsCard,
  SettingsRow,
  SettingsSection,
} from "../../settings/components/settings-layout";
import { useT } from "../../i18n";

// Connection checks are only meaningful for the built-in local runtimes the
// daemon can inspect; custom profiles run an arbitrary command it cannot
// diagnose.
const CONNECTION_PROVIDERS = new Set(["hermes", "claude", "codex"]);
const IN_FLIGHT = new Set(["pending", "running", "verifying"]);

type ConnectionClient = Pick<
  typeof api,
  "getAgentConnection" | "requestAgentConnection"
>;

function StepIcon({ status }: { status: AgentConnectionStep["status"] }) {
  if (status === "passed") return <CircleCheck className="size-3.5 text-success" />;
  if (status === "failed") return <XCircle className="size-3.5 text-destructive" />;
  return <CircleDashed className="size-3.5 text-muted-foreground" />;
}

export function AgentConnectionSection({
  agentId,
  runtime,
  canEdit,
  client = api,
  pollIntervalMs = 2000,
}: {
  agentId: string;
  runtime: AgentRuntime | null;
  canEdit: boolean;
  client?: ConnectionClient;
  pollIntervalMs?: number;
}) {
  const { t } = useT("agents");
  const [request, setRequest] = React.useState<AgentConnection | null>(null);
  const [busy, setBusy] = React.useState<AgentConnectionAction | null>(null);
  const [queueFailed, setQueueFailed] = React.useState(false);

  const supported =
    !!runtime &&
    runtime.runtime_mode === "local" &&
    CONNECTION_PROVIDERS.has(runtime.provider);

  React.useEffect(() => {
    if (!supported) return;
    let cancelled = false;
    client
      .getAgentConnection(agentId)
      .then((next) => {
        if (!cancelled) setRequest(next);
      })
      .catch(() => {});
    return () => {
      cancelled = true;
    };
  }, [agentId, client, supported]);

  const inFlight = request != null && IN_FLIGHT.has(request.status);

  React.useEffect(() => {
    if (!inFlight || !supported || pollIntervalMs <= 0) return;
    const handle = setTimeout(() => {
      client
        .getAgentConnection(agentId)
        .then(setRequest)
        .catch(() => {});
    }, pollIntervalMs);
    return () => clearTimeout(handle);
  }, [agentId, client, inFlight, pollIntervalMs, request, supported]);

  if (!supported) return null;

  const run = async (action: AgentConnectionAction) => {
    setBusy(action);
    setQueueFailed(false);
    try {
      setRequest(await client.requestAgentConnection(agentId, action));
    } catch {
      setQueueFailed(true);
    } finally {
      setBusy(null);
    }
  };

  // The server refuses recovery while the runtime is healthy; mirroring its
  // own field here keeps the control honest instead of optimistic.
  const runtimeOnline = runtime.status === "online";
  const disabled = !canEdit || busy !== null || inFlight;

  const statusText = (() => {
    if (!request) return null;
    switch (request.status) {
      case "pending":
        return t(($) => $.connection.waiting_for_daemon);
      case "running":
        return t(($) => $.connection.check_running);
      case "verifying":
        return t(($) => $.connection.waiting_heartbeat);
      case "completed":
        return request.action === "recover"
          ? t(($) => $.connection.completed)
          : t(($) => $.connection.check_passed);
      case "failed":
        return request.action === "recover"
          ? t(($) => $.connection.failed)
          : t(($) => $.connection.check_failed);
      default:
        return null;
    }
  })();

  const stepLabel = (step: AgentConnectionStep) => {
    switch (step.name) {
      case "dns":
        return t(($) => $.connection.step.dns);
      case "multica":
        return t(($) => $.connection.step.multica);
      case "cli":
        return t(($) => $.connection.step.cli);
      case "reconnect":
        return t(($) => $.connection.step.reconnect);
      default:
        return step.name;
    }
  };

  const codeText = (code: string) => {
    switch (code) {
      case "dns_failed":
        return t(($) => $.connection.code.dns_failed);
      case "connect_failed":
        return t(($) => $.connection.code.connect_failed);
      case "tls_failed":
        return t(($) => $.connection.code.tls_failed);
      case "auth_failed":
        return t(($) => $.connection.code.auth_failed);
      case "server_failed":
        return t(($) => $.connection.code.server_failed);
      case "cli_unavailable":
        return t(($) => $.connection.code.cli_unavailable);
      case "runtime_busy":
        return t(($) => $.connection.code.runtime_busy);
      case "reconnect_failed":
        return t(($) => $.connection.code.reconnect_failed);
      case "heartbeat_missing":
        return t(($) => $.connection.code.heartbeat_missing);
      case "runtime_changed":
        return t(($) => $.connection.code.runtime_changed);
      case "daemon_unreachable":
        return t(($) => $.connection.code.daemon_unreachable);
      default:
        return "";
    }
  };

  return (
    <SettingsSection title={t(($) => $.connection.title)}>
      <SettingsCard>
        <SettingsRow
          label={t(($) => $.connection.check)}
          description={t(($) => $.connection.check_description)}
        >
          <Button
            variant="outline"
            size="sm"
            disabled={disabled}
            onClick={() => void run("check")}
          >
            {busy === "check" ? (
              <Loader2 className="animate-spin" />
            ) : (
              <PlugZap />
            )}
            {t(($) => $.connection.check)}
          </Button>
        </SettingsRow>
        <SettingsRow
          label={t(($) => $.connection.recover)}
          description={
            runtimeOnline
              ? t(($) => $.connection.recover_offline_only)
              : t(($) => $.connection.recover_description)
          }
        >
          <Button
            variant="outline"
            size="sm"
            disabled={disabled || runtimeOnline}
            onClick={() => void run("recover")}
          >
            {busy === "recover" ? (
              <Loader2 className="animate-spin" />
            ) : (
              <RotateCw />
            )}
            {t(($) => $.connection.recover)}
          </Button>
        </SettingsRow>
      </SettingsCard>

      {queueFailed ? (
        <p className="mt-2 text-caption text-destructive">
          {t(($) => $.connection.queue_failed)}
        </p>
      ) : null}

      {request && (statusText || request.steps.length > 0) ? (
        <div className="mt-2 space-y-1.5">
          {statusText ? (
            <p
              className={
                request.status === "failed"
                  ? "text-caption text-destructive"
                  : "text-caption text-muted-foreground"
              }
            >
              {statusText}
            </p>
          ) : null}
          {request.steps.length > 0 ? (
            <ul className="space-y-1">
              {request.steps.map((step) => (
                <li
                  key={step.name}
                  className="flex items-center gap-2 text-caption text-muted-foreground"
                >
                  <StepIcon status={step.status} />
                  <span>{stepLabel(step)}</span>
                  {step.status === "failed" && step.code ? (
                    <span className="text-destructive">{codeText(step.code)}</span>
                  ) : null}
                </li>
              ))}
            </ul>
          ) : null}
        </div>
      ) : null}
    </SettingsSection>
  );
}
