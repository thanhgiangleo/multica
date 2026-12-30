"use client";

import { useEffect, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { api } from "@multica/core/api";
import { useCurrentWorkspace } from "@multica/core/paths";
import { terminalUrlFromCollabUrl, useWS } from "@multica/core/realtime";
import { Button } from "@multica/ui/components/ui/button";
import { useT } from "../../i18n";
import { enableSelectMode } from "./terminal-select-mode";
import { TerminalPreviewTab } from "./terminal-preview-tab";

type Phase = "connecting" | "connected" | "closed" | "error";

function LiveTerminal({ workspaceId, label }: { workspaceId: string; label: string }) {
  const { t } = useT("settings");
  const { collabUrl } = useWS();
  const hostRef = useRef<HTMLDivElement>(null);
  const [phase, setPhase] = useState<Phase>("connecting");
  const [attempt, setAttempt] = useState(0);
  const [selectMode, setSelectMode] = useState(false);

  useEffect(() => {
    let disposed = false;
    let cleanup = () => {};
    setPhase("connecting");
    (async () => {
      const [{ Terminal }, { FitAddon }, { ClipboardAddon }] = await Promise.all([
        import("@xterm/xterm"),
        import("@xterm/addon-fit"),
        import("@xterm/addon-clipboard"),
      ]);
      await import("@xterm/xterm/css/xterm.css");
      if (disposed || !hostRef.current) return;
      const term = new Terminal({
        cursorBlink: true,
        fontFamily: "monospace",
        fontSize: 13,
        scrollback: 5000,
        // Option+drag selects even while the remote app (tmux) tracks the mouse.
        macOptionClickForcesSelection: true,
      });
      const fit = new FitAddon();
      term.loadAddon(fit);
      // OSC 52: lets tmux/vim copy into the browser clipboard.
      term.loadAddon(new ClipboardAddon());
      // Ctrl/Cmd+C copies a selection instead of sending ^C; with no
      // selection it still interrupts. Ctrl+Shift+C/V always copy/paste.
      term.attachCustomKeyEventHandler((event) => {
        if (event.type !== "keydown") return true;
        const mod = event.ctrlKey || event.metaKey;
        if (mod && event.key.toLowerCase() === "c" && (event.shiftKey || term.hasSelection())) {
          if (term.hasSelection()) void navigator.clipboard?.writeText(term.getSelection());
          return false;
        }
        return true;
      });
      // On the alternate screen (tmux, less, vim) xterm turns the wheel into
      // arrow keys, which pages through shell history. Only let the wheel act
      // when the app asked for mouse events or the normal scrollback applies.
      term.attachCustomWheelEventHandler(() =>
        term.buffer.active.type !== "alternate" || term.modes.mouseTrackingMode !== "none",
      );
      term.open(hostRef.current);
      fit.fit();
      let ws: WebSocket | null = null;
      const onResize = () => {
        fit.fit();
        if (ws?.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: "resize", cols: term.cols, rows: term.rows }));
        }
      };
      window.addEventListener("resize", onResize);
      cleanup = () => {
        window.removeEventListener("resize", onResize);
        ws?.close();
        term.dispose();
      };
      try {
        const { ticket } = await api.createTerminalTicket(workspaceId);
        if (disposed) return;
        if (!ticket) throw new Error("no ticket");
        const url = new URL(terminalUrlFromCollabUrl(collabUrl));
        url.searchParams.set("workspace_id", workspaceId);
        url.searchParams.set("ticket", ticket);
        ws = new WebSocket(url.toString());
        ws.binaryType = "arraybuffer";
        ws.onopen = () => {
          if (disposed) return;
          setPhase("connected");
          onResize();
          term.focus();
        };
        ws.onmessage = (event) => {
          if (disposed) return;
          if (typeof event.data === "string") {
            try {
              const msg = JSON.parse(event.data) as { type?: string; message?: string };
              if (msg.type === "error") term.writeln(`\r\n[${msg.message ?? "error"}]`);
            } catch { /* ignore */ }
          } else {
            term.write(new Uint8Array(event.data as ArrayBuffer));
          }
        };
        ws.onclose = () => { if (!disposed) setPhase((p) => (p === "connected" ? "closed" : "error")); };
        ws.onerror = () => { if (!disposed) setPhase("error"); };
        const encoder = new TextEncoder();
        term.onData((data) => { if (ws?.readyState === WebSocket.OPEN) ws.send(encoder.encode(data)); });
      } catch {
        if (!disposed) setPhase("error");
      }
    })().catch(() => {
      if (!disposed) setPhase("error");
    });
    return () => { disposed = true; cleanup(); };
  }, [workspaceId, collabUrl, attempt]);

  useEffect(() => {
    const host = hostRef.current;
    return host && selectMode ? enableSelectMode(host) : undefined;
  }, [selectMode]);

  return (
    <div className="space-y-3 rounded-lg border bg-muted/30 p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="font-medium">{label}</span>
        <div className="flex flex-wrap items-center gap-2">
          <span role="status" className="text-body text-muted-foreground">{t(($) => $.terminal_live.status[phase])}</span>
          <Button
            variant={selectMode ? "default" : "outline"}
            size="sm"
            aria-pressed={selectMode}
            onClick={() => { setSelectMode((on) => !on); }}
          >
            {t(($) => $.terminal_live.select_text)}
          </Button>
          <Button type="button" variant="outline" size="sm" onClick={() => setAttempt((n) => n + 1)}>
            {t(($) => $.terminal_live.reconnect)}
          </Button>
        </div>
      </div>
      <div ref={hostRef} aria-label={t(($) => $.terminal_preview.output)} className="h-[calc(100vh-18rem)] min-h-64 overflow-hidden rounded-md border bg-black p-2" />
    </div>
  );
}

export function TerminalTab() {
  const { t } = useT("settings");
  const workspace = useCurrentWorkspace();
  const status = useQuery({
    queryKey: ["workspaces", workspace?.id ?? "", "terminal-status"],
    queryFn: () => api.getTerminalStatus(workspace!.id),
    enabled: !!workspace?.id,
    staleTime: 60_000,
  });
  if (status.data?.enabled && workspace) {
    return (
      <div className="space-y-3">
        <p className="text-body text-muted-foreground">{t(($) => $.terminal_live.description)}</p>
        <LiveTerminal key={workspace.id} workspaceId={workspace.id} label={status.data.label || "SSH"} />
      </div>
    );
  }
  return <TerminalPreviewTab />;
}
