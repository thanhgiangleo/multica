"use client";

import { useMemo, useState } from "react";
import { Bot, Filter, X } from "@multica/ui/icons";
import { Button } from "@multica/ui/components/ui/button";
import {
  PickerEmpty,
  PickerItem,
  PickerSection,
  PropertyPicker,
} from "../../issues/components/pickers/property-picker";
import { matchesPinyin } from "../../editor/extensions/pinyin-match";
import type { Agent } from "@multica/core/types";
import { useT } from "../../i18n";

/**
 * Agent filter for the chat thread list. The trigger sits in the list header
 * beside the search pill: a plain funnel while nothing is selected, a
 * brandSubtle chip while a filter is on — the agent's name for one, "N
 * agents" for several. The popover lists the workspace's agents grouped
 * My agents / Others with the same pinyin-aware name search the new-chat
 * picker uses; rows toggle, so several agents can be selected at once.
 * "All agents" (and the footer clear) empties the selection.
 */
export function ChatAgentFilter({
  agents,
  userId,
  selectedAgentIds,
  onToggle,
  onClear,
}: {
  agents: Agent[];
  userId: string | undefined;
  selectedAgentIds: ReadonlySet<string>;
  onToggle: (agentId: string) => void;
  onClear: () => void;
}) {
  const { t } = useT("chat");
  const [open, setOpen] = useState(false);
  const [filter, setFilter] = useState("");

  const selectedAgents = useMemo(
    () => agents.filter((a) => selectedAgentIds.has(a.id)),
    [agents, selectedAgentIds],
  );

  const { mine, others } = useMemo(() => {
    const mine: Agent[] = [];
    const others: Agent[] = [];
    for (const a of agents) {
      if (a.owner_id === userId) mine.push(a);
      else others.push(a);
    }
    return { mine, others };
  }, [agents, userId]);

  const query = filter.trim().toLowerCase();
  const matches = (name: string) =>
    !query || name.toLowerCase().includes(query) || matchesPinyin(name, query);
  const filteredMine = mine.filter((agent) => matches(agent.name));
  const filteredOthers = others.filter((agent) => matches(agent.name));

  const pick = (agentId: string | null) => {
    if (agentId === null) onClear();
    else onToggle(agentId);
    setOpen(false);
  };

  const chipLabel =
    selectedAgents.length === 1
      ? selectedAgents[0]?.name ?? ""
      : selectedAgents.length > 1
        ? t(($) => $.page.agent_filter_count, { count: selectedAgents.length })
        : "";

  return (
    <PropertyPicker
      open={open}
      onOpenChange={setOpen}
      width="w-64"
      align="start"
      side="bottom"
      searchable
      searchPlaceholder={t(($) => $.window.agent_filter_placeholder)}
      onSearchChange={setFilter}
      triggerRender={
        <Button
          variant={selectedAgents.length > 0 ? "brandSubtle" : "ghost"}
          size="sm"
          aria-label={t(($) => $.page.agent_filter_label)}
          className="max-w-[9.5rem] gap-1.5 text-caption"
        />
      }
      trigger={
        <>
          <Filter className="size-3.5 shrink-0" />
          {chipLabel && <span className="truncate">{chipLabel}</span>}
        </>
      }
    >
      <PickerItem
        selected={selectedAgents.length === 0}
        emptyValue
        onClick={() => pick(null)}
      >
        <Bot className="size-4 shrink-0 text-muted-foreground" />
        <span className="truncate flex-1">{t(($) => $.page.agent_filter_all)}</span>
      </PickerItem>
      {filteredMine.length === 0 && filteredOthers.length === 0 ? (
        <PickerEmpty />
      ) : (
        <>
          {filteredMine.length > 0 && (
            <PickerSection label={t(($) => $.window.my_agents)}>
              {filteredMine.map((agent) => (
                <AgentFilterRow
                  key={agent.id}
                  agent={agent}
                  selected={selectedAgentIds.has(agent.id)}
                  onSelect={pick}
                />
              ))}
            </PickerSection>
          )}
          {filteredOthers.length > 0 && (
            <PickerSection label={t(($) => $.window.others)}>
              {filteredOthers.map((agent) => (
                <AgentFilterRow
                  key={agent.id}
                  agent={agent}
                  selected={selectedAgentIds.has(agent.id)}
                  onSelect={pick}
                />
              ))}
            </PickerSection>
          )}
        </>
      )}
      {selectedAgents.length > 0 && (
        <div className="border-t p-1">
          <Button
            variant="ghost"
            size="sm"
            onClick={() => pick(null)}
            className="w-full justify-center gap-1.5 text-caption text-muted-foreground"
          >
            <X className="size-3.5 shrink-0" />
            {t(($) => $.page.agent_filter_clear)}
          </Button>
        </div>
      )}
    </PropertyPicker>
  );
}

function AgentFilterRow({
  agent,
  selected,
  onSelect,
}: {
  agent: Agent;
  selected: boolean;
  onSelect: (agentId: string | null) => void;
}) {
  return (
    <PickerItem selected={selected} onClick={() => onSelect(agent.id)}>
      <span className="truncate flex-1">{agent.name}</span>
    </PickerItem>
  );
}
