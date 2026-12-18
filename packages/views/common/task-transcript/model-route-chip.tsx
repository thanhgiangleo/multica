"use client";

import type { AgentTask } from "@multica/core/types";
import { Brain } from "@multica/ui/icons";
import { Tooltip, TooltipTrigger, TooltipContent } from "@multica/ui/components/ui/tooltip";
import { cn } from "@multica/ui/lib/utils";
import { useT } from "../../i18n";

export function shortModelName(model: string): string {
  return model.split("/").filter(Boolean).at(-1) ?? model;
}

export function ModelRouteChip({ route, compact = false }: { route: AgentTask["model_route"]; compact?: boolean }) {
  const { t } = useT("agents");
  if (!route?.model) return null;
  const label = `${shortModelName(route.model)} · ${route.thinking || "?"}`;
  const configured = route.source !== "reported";
  return <Tooltip>
    <TooltipTrigger render={<span tabIndex={0} aria-label={label} data-model-route
      className={cn("inline-flex min-w-0 max-w-64 shrink items-center gap-1 rounded-full border px-2 py-0.5 text-caption text-foreground",
        route.fallback && "border-warning/50 bg-warning/15 text-foreground",
        configured && "border-dashed",
        compact && "@max-[32rem]/run:max-w-6 @max-[32rem]/run:px-1")} />}>
      <Brain aria-hidden className="size-3 shrink-0" />
      <span className={cn("truncate", compact && "@max-[32rem]/run:hidden")}>{label}</span>
      {route.fallback && <span className={cn("shrink-0 font-medium uppercase", compact && "@max-[32rem]/run:hidden")}>{t(($) => $.transcript.model_fallback)}</span>}
    </TooltipTrigger>
    <TooltipContent className="max-w-80 flex-col items-start break-all">
      <span>{route.model}</span>
      <span>{t(($) => $.creation_studio.thinking_label)}: {route.thinking || "?"}</span>
      {route.requested && <span>{route.requested}</span>}
      {configured && <span>{t(($) => $.transcript.model_configured_only)}</span>}
      {route.fallback && <span>{t(($) => $.transcript.model_fallback)}: {route.fallback_source}</span>}
    </TooltipContent>
  </Tooltip>;
}
