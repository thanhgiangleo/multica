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
type Change = { at: string; label: string; owner?: string; state: string };

// Past nine minutes a five-minute scan was missed.
const STALE_SECONDS = 9 * 60;

const LAMP: Record<string, string> = { connected: "bg-success", disconnected: "bg-destructive", unconfigured: "bg-warning" };
const TILE: Record<string, string> = {
  connected: "border-success/25 bg-success-soft",
  disconnected: "border-destructive/60 bg-card shadow-surface",
  unconfigured: "border-dashed border-warning bg-warning-soft",
};
const GRID = "grid grid-cols-2 gap-2 sm:grid-cols-3 lg:grid-cols-4 xl:grid-cols-6 2xl:grid-cols-8";

/** Share of machines per state, drawn as one ring. */
function Ring({ up, down, total, stale, label }: { up: number; down: number; total: number; stale: boolean; label: string }) {
  const share = total ? (up / total) * 100 : 0;
  const downShare = total ? (down / total) * 100 : 0;
  const circle = { cx: 21, cy: 21, r: 15.915, fill: "none", strokeWidth: 4.5 };
  return (
    <div className="relative size-32 shrink-0">
      <svg viewBox="0 0 42 42" className="size-full -rotate-90" aria-hidden="true">
        <circle {...circle} className={stale ? "stroke-muted" : "stroke-warning"} />
        <circle {...circle} className={stale ? "stroke-muted-foreground" : "stroke-success"} strokeDasharray={`${share} ${100 - share}`} />
        <circle {...circle} className={stale ? "stroke-muted-foreground" : "stroke-destructive"} strokeDasharray={`${downShare} ${100 - downShare}`} strokeDashoffset={-share} />
      </svg>
      <div className="absolute inset-0 flex flex-col items-center justify-center">
        <span className="font-mono text-2xl font-semibold tabular-nums">{Math.floor(share)}%</span>
        <span className="max-w-20 text-center text-muted-foreground text-caption leading-tight">{label}</span>
      </div>
    </div>
  );
}

/** A thin proportional bar; `value` is 0 to 1. */
function Meter({ value, className }: { value: number; className: string }) {
  return (
    <svg viewBox="0 0 100 4" preserveAspectRatio="none" className="h-1.5 w-full overflow-hidden rounded-full bg-muted" aria-hidden="true">
      <rect width={Math.max(0, Math.min(1, value)) * 100} height="4" className={className} />
    </svg>
  );
}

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
        found.push({ at: new Date().toISOString(), label: target.label, owner: target.owner, state: target.state });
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
  const monitor = useQuery({ ...vpnMonitorOptions(workspace, user), refetchInterval: (query) =>
    query.state.data?.snapshot?.targets.some((x) => x.signal) ? 3_000 : 15_000 });
  const board = useRef<HTMLDivElement>(null);
  const now = useNow();
  const snapshot = monitor.isError ? null : (monitor.data?.snapshot ?? null);
  const changes = useChanges(snapshot);
  // Age comes from the server; only the time since that response is added locally.
  const age = snapshot ? snapshot.age_seconds + Math.max(0, now - monitor.dataUpdatedAt) / 1000 : 0;
  // A machine without a VPN profile has nothing to disconnect from.
  const targets = (snapshot?.targets ?? []).map((x) =>
    x.state === "disconnected" && x.vpn_profile === false ? { ...x, state: "unconfigured" } : x)
    // A fixed order: a status change must never move a tile.
    .sort((a, b) => a.label.localeCompare(b.label));
  // Only machines that do not report themselves depend on the age of the fleet scan.
  const stale = age > STALE_SECONDS && (targets.length === 0 || targets.some((x) => !x.signal));
  const count = (state: string) => targets.filter((x) => x.state === state).length;
  const down = targets.filter((x) => x.state === "disconnected");
  const changed = new Set(changes.filter((c) => now - Date.parse(c.at) < 60_000).map((c) => c.label));
  const groups = [...new Set(targets.map((x) => x.group))].sort();
  const stateLabel = (state: string) =>
    state === "connected" ? t(($) => $.vpn_monitor.connected) :
      state === "disconnected" ? t(($) => $.vpn_monitor.disconnected) :
        state === "unconfigured" ? t(($) => $.vpn_monitor.unconfigured) : t(($) => $.vpn_monitor.unmeasured);

  const tile = (target: Target) => {
    const up = target.state === "connected";
    const down = target.state === "disconnected";
    const name = target.label.startsWith(`${target.group}/`) ? target.label.slice(target.group.length + 1) : target.label;
    const who = target.owner || name;
    const machine = who === name ? "" : name;
    // A reporting machine stays current even when the fleet scan is old.
    const old = stale && !target.signal;
    return (
      <li
        key={target.label}
        className={cn(
          // Room for the runtime badge is always kept, so a tile never changes height.
          "min-h-24 min-w-0 rounded-xl border px-3 py-2",
          old ? "bg-muted opacity-70" : (TILE[target.state] ?? "border-dashed bg-muted"),
          !old && changed.has(target.label) && "ring-2 ring-warning",
        )}
      >
        <p className="flex items-center gap-2">
          <span aria-hidden="true" className="relative flex size-2.5 shrink-0">
            {!old && down && <span className={cn("absolute inset-0 rounded-full opacity-60 motion-safe:animate-ping", LAMP[target.state])} />}
            <span className={cn("relative size-2.5 rounded-full", old ? "bg-muted-foreground" : (LAMP[target.state] ?? "bg-muted-foreground"))} />
          </span>
          <span className="truncate font-mono font-medium" title={target.label}>{who}</span>
        </p>
        <p className={cn("flex flex-wrap items-center justify-between gap-1 text-caption", !old && down ? "text-destructive" : "text-muted-foreground")}>
          {target.signal && (
            <span className={cn("shrink-0 rounded-full px-1.5 text-caption font-semibold", target.signal === "live" ? "bg-success-soft text-success" : "bg-warning-soft text-warning")}>
              {target.signal === "live" ? t(($) => $.vpn_monitor.live) : t(($) => $.vpn_monitor.lost)}
            </span>
          )}
          <span className={cn(up && !old && "sr-only", target.signal === "lost" && "sr-only")}>
            {old ? t(($) => $.vpn_monitor.last_known, { state: stateLabel(target.state) }) : stateLabel(target.state)}
          </span>
          <span className="ml-auto shrink-0 text-muted-foreground">
            {machine && <span className="font-mono">{machine} · </span>}{target.engine}
          </span>
        </p>
        {(target.runtime === "missing" || target.runtime === "stopped") && (
          <p className="mt-1 w-fit rounded-full bg-info-soft px-1.5 text-caption font-semibold text-info">
            {target.runtime === "missing" ? t(($) => $.vpn_monitor.no_runtime) : t(($) => $.vpn_monitor.runtime_stopped)}
          </p>
        )}
      </li>
    );
  };

  const connected = count("connected");
  const counters = [
    { key: "connected", label: t(($) => $.vpn_monitor.connected), value: connected, tone: "text-success", card: "bg-success-soft" },
    { key: "disconnected", label: t(($) => $.vpn_monitor.disconnected), value: down.length, tone: "text-destructive", card: "bg-destructive-soft" },
    { key: "unconfigured", label: t(($) => $.vpn_monitor.unconfigured), value: count("unconfigured"), tone: "text-warning", card: "bg-warning-soft" },
    { key: "runtime", label: t(($) => $.vpn_monitor.no_runtime), value: targets.filter((x) => x.runtime === "missing").length, tone: "text-info", card: "bg-info-soft" },
  ];
  const live = Boolean(snapshot) && !stale;

  return (
    <div ref={board} className="flex min-h-0 flex-1 flex-col bg-background">
      <PageHeader className="justify-between gap-3">
        <h1 className="flex items-center gap-2 text-body font-semibold">
          <span
            aria-hidden="true"
            className={cn("size-2.5 rounded-full", live ? "bg-success motion-safe:animate-pulse" : "bg-warning")}
          />
          {t(($) => $.vpn_monitor.title)}
        </h1>
        <div className="flex items-center gap-3">
          <span className="font-mono text-body font-semibold tabular-nums">{new Date(now).toLocaleTimeString()}</span>
          <Button
            variant="outline"
            size="sm"
            onClick={() => void (document.fullscreenElement ? document.exitFullscreen() : board.current?.requestFullscreen())}
          >
            {t(($) => $.vpn_monitor.fullscreen)}
          </Button>
        </div>
      </PageHeader>
      <div className="min-h-0 flex-1 space-y-5 overflow-y-auto p-5">
        {!snapshot && (
          <p role="status" className="text-muted-foreground">
            {monitor.isError ? t(($) => $.vpn_monitor.failed) : t(($) => $.vpn_monitor.waiting)}
          </p>
        )}
        {snapshot && (
          <>
            {stale && <p role="status" className="rounded-xl bg-warning-soft p-3 text-warning">{t(($) => $.vpn_monitor.stale)}</p>}
            {snapshot.incomplete.length > 0 && (
              <p role="status" className="rounded-xl bg-warning-soft p-3 text-warning">{t(($) => $.vpn_monitor.incomplete, { sources: snapshot.incomplete.join(", ") })}</p>
            )}
            <div className="flex flex-col items-center gap-5 rounded-2xl border bg-card p-5 shadow-surface lg:flex-row">
              <Ring up={connected} down={down.length} total={targets.length} stale={stale} label={stale ? t(($) => $.vpn_monitor.unmeasured) : t(($) => $.vpn_monitor.connected)} />
              <div className="w-full min-w-0 flex-1 space-y-4">
                <dl className="grid grid-cols-2 gap-3 md:grid-cols-4">
                  {counters.map((c) => (
                    <div key={c.key} data-testid={`vpn-count-${c.key}`} className={cn("rounded-xl p-3", stale ? "bg-muted" : c.card)}>
                      <dt className="text-muted-foreground text-caption">{c.label}</dt>
                      <dd className={cn("font-mono text-4xl font-semibold tabular-nums", stale ? "text-muted-foreground" : c.tone)}>{c.value}</dd>
                    </div>
                  ))}
                </dl>
              </div>
            </div>
            {targets.length === 0 && <p className="text-muted-foreground">{t(($) => $.vpn_monitor.empty)}</p>}
            {groups.map((group) => {
              const all = targets.filter((x) => x.group === group);
              const ok = all.filter((x) => x.state === "connected").length;
              return (
                <section key={group} className="space-y-3 rounded-2xl border bg-card p-4 shadow-surface" aria-label={group}>
                  <div className="flex items-center gap-3">
                    <h2 className="shrink-0 text-body font-semibold">{group}</h2>
                    <Meter value={ok / all.length} className={stale ? "fill-muted-foreground" : "fill-success"} />
                    <span className="shrink-0 font-mono text-caption text-muted-foreground tabular-nums">{ok}/{all.length}</span>
                  </div>
                  <ul className={GRID}>{all.map(tile)}</ul>
                </section>
              );
            })}
            {changes.length > 0 && (
              <section className="space-y-1 rounded-2xl border bg-card p-4" aria-label={t(($) => $.vpn_monitor.changes)}>
                <h2 className="text-body font-semibold">{t(($) => $.vpn_monitor.changes)}</h2>
                <ul className="font-mono text-caption">
                  {changes.map((c) => (
                    <li key={`${c.at}-${c.label}`}>{new Date(c.at).toLocaleTimeString()} · {c.owner ? `${c.owner} (${c.label})` : c.label} → {stateLabel(c.state)}</li>
                  ))}
                </ul>
              </section>
            )}
            <p className="text-muted-foreground text-caption">{t(($) => $.vpn_monitor.meaning)}</p>
          </>
        )}
      </div>
    </div>
  );
}
