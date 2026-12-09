"use client";

import { useState } from "react";
import { Button } from "@multica/ui/components/ui/button";
import { Input } from "@multica/ui/components/ui/input";
import { SettingsTab } from "./settings-layout";

const welcome = "ZBS2 demo console. No SSH or host access. Type help to begin.";

function demoResponse(command: string): string {
  switch (command) {
    case "help": return "Available demo commands: help, hostname, whoami, pwd, clear";
    case "hostname": return "zbs2-demo";
    case "whoami": return "demo-owner";
    case "pwd": return "/demo";
    default: return "Unsupported demo command";
  }
}

export function TerminalPreviewTab() {
  const [command, setCommand] = useState("");
  const [lines, setLines] = useState<string[]>([welcome]);
  return (
    <SettingsTab title="Terminal" scope="workspace" description="Workspace owner only. Simulation; live SSH is not configured.">
      <div className="space-y-3 rounded-lg border bg-muted/30 p-4">
        <div className="flex items-center justify-between gap-2">
          <span className="font-medium">ZBS2 / Demo</span>
          <Button variant="outline" size="sm" onClick={() => { setLines([welcome]); setCommand(""); }}>Reset session</Button>
        </div>
        <pre role="log" aria-label="Terminal output" className="h-64 overflow-auto whitespace-pre-wrap break-all rounded-md border bg-background p-3 font-mono text-sm">{lines.join("\n")}</pre>
        <form className="flex gap-2" onSubmit={(event) => {
          event.preventDefault();
          const value = command.trim();
          if (!value) return;
          setLines((previous) => value === "clear" ? [] : [...previous, `$ ${value}`, demoResponse(value)].slice(-200));
          setCommand("");
        }}>
          <Input aria-label="Command" autoComplete="off" spellCheck={false} maxLength={256} value={command} onChange={(event) => setCommand(event.target.value)} placeholder="help" className="font-mono" />
          <Button type="submit" disabled={!command.trim()}>Run</Button>
        </form>
      </div>
    </SettingsTab>
  );
}
