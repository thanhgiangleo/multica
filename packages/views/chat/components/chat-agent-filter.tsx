"use client";

import { useMemo, useState } from "react";
import { Bot, Filter } from "@multica/ui/icons";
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
 * brandSubtle chip naming the agent once a filter is on. The popover lists
 * the workspace's agents grouped My agents / Others with the same
 * pinyin-aware name search the new-chat picker uses; the pinned "All agents"
 * row lifts the filter.
 */
export function ChatAgentFilter({
  agents,
  userId,
  selectedAgentId,
  onSelect,
}: {
  agents: Agent[];
  userId: string | undefined;
  selectedAgentId: string | null;
  onSelect: (agentId: string | null) => void;
}) {
  const { t } = useT("chat");
  const [open, setOpen] = useState(false);
  const [filter, setFilter] = useState("");
  const selectedAgent = agents.find((a) => a.id === selectedAgentId) ?? null;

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
    onSelect(agentId);
    setOpen(false);
  };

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
          variant={selectedAgent ? "brandSubtle" : "ghost"}
          size="sm"
          aria-label={t(($) => $.page.agent_filter_label)}
          className="max-w-[9.5rem] gap-1.5 text-caption"
        />
      }
      trigger={
        <>
          <Filter className="size-3.5 shrink-0" />
          {selectedAgent && <span className="truncate">{selectedAgent.name}</span>}
        </>
      }
    >
      <PickerItem selected={!selectedAgentId} emptyValue onClick={() => pick(null)}>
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
                  selected={agent.id === selectedAgentId}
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
                  selected={agent.id === selectedAgentId}
                  onSelect={pick}
                />
              ))}
            </PickerSection>
          )}
        </>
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
