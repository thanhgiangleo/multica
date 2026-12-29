"use client";

import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { getVPNMonitor } from "@multica/core/zbs";
import { ApiError } from "@multica/core/api";
import { Button } from "@multica/ui/components/ui/button";
import type { Project } from "@multica/core/types";
import { useT } from "../i18n";

export const VPN_MONITOR_TAB = "vpn-monitor";

export function vpnMonitorDenied(error: unknown) {
  return error instanceof ApiError && [401, 403, 404].includes(error.status);
}

export function useVPNMonitor(workspace: string, project: Project | undefined, user: string | undefined, active: boolean) {
  return useQuery({
    queryKey: ["zbs-vpn-monitor", workspace, project?.id, user],
    queryFn: ({ signal }) => getVPNMonitor(workspace, project?.id ?? "", signal),
    enabled: Boolean(workspace && user && project?.visibility === "private" && project.lead_id === user),
    retry: false,
    gcTime: 0,
    refetchInterval: (query) => active && query.state.data && !vpnMonitorDenied(query.state.error) ? 30_000 : false,
  });
}

export function useVPNMonitorTitle() {
  const { t } = useT("zbs");
  return t(($) => $.vpn_monitor.title);
}

export function VPNMonitorPanel({ monitor }: { monitor: ReturnType<typeof useVPNMonitor> }) {
  const { t } = useT("zbs");
  const title = t(($) => $.vpn_monitor.title);
  const snapshot = monitor.isError ? null : monitor.data?.snapshot;
  // Re-evaluate staleness even when no request completes (for example while offline).
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 30_000);
    return () => clearInterval(timer);
  }, []);
  const age = snapshot ? snapshot.age_seconds * 1000 + Math.max(0, now - (monitor.data ? monitor.dataUpdatedAt : now)) : 0;
  // The fleet is scanned every five minutes; past nine minutes a scan was missed.
  const stale = Boolean(snapshot) && age > 9 * 60_000;
  const stateLabel = (state: string) =>
    state === "connected" ? t(($) => $.vpn_monitor.connected) :
      state === "disconnected" ? t(($) => $.vpn_monitor.disconnected) : t(($) => $.vpn_monitor.unmeasured);
  const groups = new Map<string, NonNullable<typeof snapshot>["targets"]>();
  for (const target of snapshot?.targets ?? []) {
    const group = groups.get(target.group) ?? [];
    group.push(target);
    groups.set(target.group, group);
  }

  return (
    <section className="min-h-0 flex-1 space-y-5 overflow-y-auto p-4" aria-label={title}>
      <header className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="text-body font-semibold">{title}</h2>
          <p className="text-muted-foreground text-caption">{t(($) => $.vpn_monitor.last_measurement, { at: snapshot ? new Date(snapshot.measured_at).toLocaleString() : t(($) => $.vpn_monitor.unavailable) })}</p>
        </div>
        <Button variant="outline" disabled={monitor.isFetching} onClick={() => void monitor.refetch()}>{t(($) => $.vpn_monitor.refresh)}</Button>
      </header>
      {stale && <p role="status" className="text-warning">{t(($) => $.vpn_monitor.stale)}</p>}
      {snapshot && snapshot.incomplete.length > 0 && (
        <p role="status" className="text-warning">{t(($) => $.vpn_monitor.incomplete, { sources: snapshot.incomplete.join(", ") })}</p>
      )}
      <p className="text-muted-foreground text-caption">{t(($) => $.vpn_monitor.meaning)}</p>
      {!snapshot && <p role="status" className="text-muted-foreground">{monitor.isError ? t(($) => $.vpn_monitor.failed) : t(($) => $.vpn_monitor.waiting)}</p>}
      {snapshot && snapshot.targets.length === 0 && <p className="text-muted-foreground">{t(($) => $.vpn_monitor.empty)}</p>}
      {[...groups].map(([group, targets]) => (
        <section key={group} className="space-y-2">
          <h3 className="text-body font-medium">{group} <span className="text-muted-foreground">({targets.length})</span></h3>
          <ul className="grid gap-2 sm:grid-cols-2 lg:grid-cols-3">
            {targets.map((target) => (
              <li key={target.label} className="min-w-0 rounded-lg border p-3">
                <p className="break-words font-medium">{target.label}</p>
                <p className="text-muted-foreground text-caption">{target.engine}</p>
                <p className={target.state === "disconnected" && !stale ? "text-destructive" : "text-muted-foreground"}>
                  {stale ? t(($) => $.vpn_monitor.last_known, { state: stateLabel(target.state) }) : stateLabel(target.state)}
                </p>
              </li>
            ))}
          </ul>
        </section>
      ))}
    </section>
  );
}
