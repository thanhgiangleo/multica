"use client";

import { useEffect, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useAuthStore } from "@multica/core/auth";
import { useWorkspaceId } from "@multica/core/hooks";
import { vpnMonitorOptions, type VPNMonitorSnapshot } from "@multica/core/zbs";
import { Button } from "@multica/ui/components/ui/button";
import { cn } from "@multica/ui/lib/utils";
import { PageHeader } from "../layout/page-header";
import { useT } from "../i18n";

type Target = VPNMonitorSnapshot["targets"][number];
type Change = { at: string; label: string; state: string };

const SCAN_SECONDS = 5 * 60;
// Past nine minutes a five-minute scan was missed.
const STALE_SECONDS = 9 * 60;

const LAMP: Record<string, string> = { connected: "bg-success", disconnected: "bg-destructive" };
const TILE: Record<string, string> = { connected: "border-success/40", disconnected: "border-destructive bg-destructive/10" };

/** Whether this viewer gets the rail entry. */
export function useVPNMonitorAvailable(workspace: string | undefined) {
  const user = useAuthStore((s) => s.user?.id);
  return useQuery(vpnMonitorOptions(workspace ?? "", user)).isSuccess;
}

function useNow() {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, []);
  return now;
}

function clock(seconds: number) {
  return `${Math.floor(seconds / 60)}:${String(Math.floor(seconds % 60)).padStart(2, "0")}`;
}

/** Targets that changed state between two snapshots seen while the board was open. */
function useChanges(snapshot: VPNMonitorSnapshot | null) {
  const previous = useRef(new Map<string, string>());
  const [changes, setChanges] = useState<Change[]>([]);
  useEffect(() => {
    if (!snapshot) return;
    const found: Change[] = [];
    for (const target of snapshot.targets) {
      const before = previous.current.get(target.label);
      if (before && before !== target.state) {
        found.push({ at: snapshot.measured_at, label: target.label, state: target.state });
      }
      previous.current.set(target.label, target.state);
    }
    if (found.length) setChanges((old) => [...found, ...old].slice(0, 20));
  }, [snapshot]);
  return changes;
}

export function VPNMonitorPage() {
  const { t } = useT("zbs");
  const workspace = useWorkspaceId();
  const user = useAuthStore((s) => s.user?.id);
  const monitor = useQuery({ ...vpnMonitorOptions(workspace, user), refetchInterval: 15_000 });
  const board = useRef<HTMLDivElement>(null);
  const now = useNow();
  const snapshot = monitor.isError ? null : (monitor.data?.snapshot ?? null);
  const changes = useChanges(snapshot);
  // Age comes from the server; only the time since that response is added locally.
  const age = snapshot ? snapshot.age_seconds + Math.max(0, now - monitor.dataUpdatedAt) / 1000 : 0;
  const stale = age > STALE_SECONDS;
  const targets = snapshot?.targets ?? [];
  const count = (state: string) => targets.filter((x) => x.state === state).length;
  const down = targets.filter((x) => x.state === "disconnected");
  const changed = new Set(changes.filter((c) => c.at === snapshot?.measured_at).map((c) => c.label));
  const groups = [...new Set(targets.map((x) => x.group))].sort();
  const stateLabel = (state: string) =>
    state === "connected" ? t(($) => $.vpn_monitor.connected) :
      state === "disconnected" ? t(($) => $.vpn_monitor.disconnected) : t(($) => $.vpn_monitor.unmeasured);

  const tile = (target: Target) => (
    <li
      key={target.label}
      className={cn(
        "min-w-0 rounded-lg border p-2",
        stale ? "opacity-60" : (TILE[target.state] ?? "border-dashed"),
        !stale && changed.has(target.label) && "ring-2 ring-warning",
      )}
    >
      <p className="flex items-center gap-2">
        <span
          aria-hidden="true"
          className={cn(
            "size-2.5 shrink-0 rounded-full",
            stale ? "bg-muted-foreground" : (LAMP[target.state] ?? "bg-muted-foreground"),
            !stale && target.state === "disconnected" && "motion-safe:animate-pulse",
          )}
        />
        <span className="truncate font-mono font-medium" title={target.label}>{target.label}</span>
      </p>
      <p className="text-muted-foreground text-caption">
        {stale ? t(($) => $.vpn_monitor.last_known, { state: stateLabel(target.state) }) : stateLabel(target.state)}
        {" · "}{target.engine}
      </p>
    </li>
  );

  const counters = [
    { key: "connected", label: t(($) => $.vpn_monitor.connected), value: count("connected"), tone: "text-success" },
    { key: "disconnected", label: t(($) => $.vpn_monitor.disconnected), value: down.length, tone: "text-destructive" },
    { key: "unmeasured", label: t(($) => $.vpn_monitor.unmeasured), value: targets.length - count("connected") - down.length, tone: "text-muted-foreground" },
    { key: "total", label: t(($) => $.vpn_monitor.total), value: targets.length, tone: "text-foreground" },
  ];

  return (
    <div ref={board} className="flex min-h-0 flex-1 flex-col bg-background">
      <PageHeader className="justify-between gap-3">
        <h1 className="flex items-center gap-2 text-body font-semibold">
          <span
            aria-hidden="true"
            className={cn("size-2.5 rounded-full", !snapshot || stale ? "bg-warning" : "bg-success motion-safe:animate-pulse")}
          />
          {t(($) => $.vpn_monitor.title)}
        </h1>
        <div className="flex items-center gap-3">
          <span className="font-mono tabular-nums">{new Date(now).toLocaleTimeString()}</span>
          <Button
            variant="outline"
            size="sm"
            onClick={() => void (document.fullscreenElement ? document.exitFullscreen() : board.current?.requestFullscreen())}
          >
            {t(($) => $.vpn_monitor.fullscreen)}
          </Button>
        </div>
      </PageHeader>
      <div className="min-h-0 flex-1 space-y-4 overflow-y-auto p-4">
        {!snapshot && (
          <p role="status" className="text-muted-foreground">
            {monitor.isError ? t(($) => $.vpn_monitor.failed) : t(($) => $.vpn_monitor.waiting)}
          </p>
        )}
        {snapshot && (
          <>
            {stale && <p role="status" className="text-warning">{t(($) => $.vpn_monitor.stale)}</p>}
            {snapshot.incomplete.length > 0 && (
              <p role="status" className="text-warning">{t(($) => $.vpn_monitor.incomplete, { sources: snapshot.incomplete.join(", ") })}</p>
            )}
            <dl className="grid grid-cols-2 gap-3 lg:grid-cols-4">
              {counters.map((c) => (
                <div key={c.key} data-testid={`vpn-count-${c.key}`} className="rounded-xl border p-3">
                  <dt className="text-muted-foreground text-caption">{c.label}</dt>
                  <dd className={cn("font-mono text-4xl font-semibold tabular-nums", stale ? "text-muted-foreground" : c.tone)}>{c.value}</dd>
                </div>
              ))}
            </dl>
            <p className="text-muted-foreground text-caption tabular-nums">
              {t(($) => $.vpn_monitor.timing, {
                at: new Date(snapshot.measured_at).toLocaleTimeString(),
                age: clock(age),
                next: clock(Math.max(0, SCAN_SECONDS - age)),
              })}
              {" · "}{t(($) => $.vpn_monitor.meaning)}
            </p>
            {targets.length === 0 && <p className="text-muted-foreground">{t(($) => $.vpn_monitor.empty)}</p>}
            {down.length > 0 && (
              <section className="space-y-2" aria-label={t(($) => $.vpn_monitor.attention)}>
                <h2 className={cn("text-body font-semibold", !stale && "text-destructive")}>{t(($) => $.vpn_monitor.attention)} ({down.length})</h2>
                <ul className="grid grid-cols-2 gap-2 md:grid-cols-4 xl:grid-cols-6">{down.map(tile)}</ul>
              </section>
            )}
            {groups.map((group) => {
              const rows = targets.filter((x) => x.group === group && x.state !== "disconnected");
              return rows.length === 0 ? null : (
                <section key={group} className="space-y-2" aria-label={group}>
                  <h2 className="text-body font-medium">{group} <span className="text-muted-foreground">({rows.length})</span></h2>
                  <ul className="grid grid-cols-2 gap-2 md:grid-cols-4 xl:grid-cols-6">{rows.map(tile)}</ul>
                </section>
              );
            })}
            {changes.length > 0 && (
              <section className="space-y-1" aria-label={t(($) => $.vpn_monitor.changes)}>
                <h2 className="text-body font-medium">{t(($) => $.vpn_monitor.changes)}</h2>
                <ul className="font-mono text-caption">
                  {changes.map((c) => (
                    <li key={`${c.at}-${c.label}`}>{new Date(c.at).toLocaleTimeString()} · {c.label} → {stateLabel(c.state)}</li>
                  ))}
                </ul>
              </section>
            )}
          </>
        )}
      </div>
    </div>
  );
}
