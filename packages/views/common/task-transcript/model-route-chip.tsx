"use client";

import type { AgentTask } from "@multica/core/types";
import { Brain } from "@multica/ui/icons";
import { Tooltip, TooltipTrigger, TooltipContent } from "@multica/ui/components/ui/tooltip";
import { cn } from "@multica/ui/lib/utils";
import { useT } from "../../i18n";

export function shortModelName(model: string): string {
  return model.split("/").filter(Boolean).at(-1) ?? model;
}

export function ModelRouteChip({ route, className }: { route: AgentTask["model_route"]; className?: string }) {
  const { t } = useT("agents");
  if (!route?.model) return null;
  const label = `${shortModelName(route.model)}${route.thinking ? ` · ${route.thinking}` : ""}`;
  const configured = route.source !== "reported";
  return <Tooltip>
    <TooltipTrigger render={<span tabIndex={0} aria-label={label} data-model-route
      className={cn("inline-flex min-w-0 max-w-64 shrink items-center gap-1 rounded-full border px-2 py-0.5 text-caption text-foreground",
        route.fallback && "border-warning/50 bg-warning/15 text-foreground",
        configured && "border-dashed",
        className)} />}>
      <Brain aria-hidden className="size-3 shrink-0" />
      <span className="truncate">{label}</span>
      {route.fallback && <span className="shrink-0 font-medium uppercase">{t(($) => $.transcript.model_fallback)}</span>}
    </TooltipTrigger>
    <TooltipContent className="max-w-80 flex-col items-start break-all">
      <span>{route.model}</span>
      <span>{t(($) => $.transcript.model_requested_thinking)}: {route.thinking || t(($) => $.transcript.model_unknown)}</span>
      {route.requested && <span>{t(($) => $.transcript.model_requested)}: {route.requested}</span>}
      {route.response_model && <span>{t(($) => $.transcript.model_response)}: {route.response_model}</span>}
      {route.evidence && <span>{t(($) => $.transcript.model_evidence)}: {route.evidence}</span>}
      {configured && <span>{t(($) => $.transcript.model_configured_only)}</span>}
      {route.fallback && <span>{t(($) => $.transcript.model_fallback)}: {route.fallback_source}</span>}
    </TooltipContent>
  </Tooltip>;
}
