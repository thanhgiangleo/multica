"use client";

import { useState } from "react";
import { Button } from "@multica/ui/components/ui/button";
import { Input } from "@multica/ui/components/ui/input";
import { useT } from "../../i18n";
import { SettingsTab } from "./settings-layout";

const MAX_HISTORY = 100;

export function TerminalPreviewTab() {
  const { t } = useT("settings");
  const [command, setCommand] = useState("");
  const [history, setHistory] = useState<{ id: number; command: string }[]>([]);
  function demoResponse(value: string) {
    switch (value.toLowerCase()) {
      case "help": return t(($) => $.terminal_preview.help);
      case "hostname": return "zbs2-demo";
      case "whoami": return "demo-owner";
      case "pwd": return "/demo";
      default: return t(($) => $.terminal_preview.unsupported);
    }
  }
  return (
    <SettingsTab title={t(($) => $.page.tabs.terminal)} scope="workspace" description={t(($) => $.terminal_preview.description)}>
      <div className="space-y-3 rounded-lg border bg-muted/30 p-4">
        <div className="flex items-center justify-between gap-2">
          <span className="font-medium">{t(($) => $.terminal_preview.target)}</span>
          <Button variant="outline" size="sm" onClick={() => { setHistory([]); setCommand(""); }}>{t(($) => $.terminal_preview.reset)}</Button>
        </div>
        <div role="log" tabIndex={0} aria-relevant="additions" aria-label={t(($) => $.terminal_preview.output)} className="h-64 overflow-auto whitespace-pre-wrap break-all rounded-md border bg-background p-3 font-mono text-sm">
          {history.length === 0 && <div>{t(($) => $.terminal_preview.welcome)}</div>}
          {history.map((item) => (
            <div key={item.id}>
              <div>{`$ ${item.command}`}</div>
              <div>{demoResponse(item.command)}</div>
            </div>
          ))}
        </div>
        <form className="flex gap-2" onSubmit={(event) => {
          event.preventDefault();
          const value = command.trim();
          if (!value) return;
          setHistory((previous) => value.toLowerCase() === "clear" ? [] : [...previous, { id: (previous.at(-1)?.id ?? 0) + 1, command: value }].slice(-MAX_HISTORY));
          setCommand("");
        }}>
          <Input aria-label={t(($) => $.terminal_preview.command)} autoComplete="off" spellCheck={false} maxLength={256} value={command} onChange={(event) => setCommand(event.target.value)} placeholder={t(($) => $.terminal_preview.placeholder)} className="font-mono" />
          <Button type="submit" disabled={!command.trim()}>{t(($) => $.terminal_preview.run)}</Button>
        </form>
      </div>
    </SettingsTab>
  );
}
