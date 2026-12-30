"use client";

import { SquareTerminal } from "@multica/ui/icons";
import { useCurrentWorkspace } from "@multica/core/paths";
import { useCurrentMember } from "@multica/core/permissions";
import { PageHeader } from "../layout/page-header";
import { useT } from "../i18n";
import { TerminalTab } from "../settings/components/terminal-tab";

/**
 * Full-page console in the sidebar. The owner check here is a visibility gate
 * only; the server enforces owner access on the ticket route.
 */
export function TerminalPage() {
  const { t } = useT("settings");
  const { t: tNav } = useT("layout");
  const workspace = useCurrentWorkspace();
  const { role, isLoading } = useCurrentMember(workspace?.id ?? "");
  const allowed = !isLoading && role === "owner";

  return (
    <div className="flex h-full min-h-0 flex-col">
      <PageHeader>
        <SquareTerminal aria-hidden="true" className="size-4 text-muted-foreground" />
        <h1 className="text-body font-medium">{tNav(($) => $.nav.terminal)}</h1>
      </PageHeader>
      <div className="min-h-0 flex-1 overflow-auto p-4">
        {allowed ? (
          <TerminalTab key={workspace?.id} />
        ) : isLoading ? null : (
          <p role="alert" className="text-body text-muted-foreground">
            {t(($) => $.terminal_live.owner_only)}
          </p>
        )}
      </div>
    </div>
  );
}
