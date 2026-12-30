"use client";

import { useState, type ReactNode } from "react";
import { ChevronDown } from "@multica/ui/icons";
import { cn } from "@multica/ui/lib/utils";
import { useT } from "../i18n";
import { PickerItem, PropertyPicker } from "../issues/components/pickers";

export type Choice = { key: string; label: string; hint?: string; icon?: ReactNode };

/** A searchable select, so that every field on the page looks and behaves the same. */
export function Picker({ label, value, choices, onSelect, header, allowCustom, className, width = "w-72" }: {
  label: string;
  value: string;
  choices: Choice[];
  onSelect: (key: string) => void;
  header?: ReactNode;
  allowCustom?: boolean;
  className?: string;
  width?: string;
}) {
  const { t } = useT("zbs");
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const needle = query.trim().toLowerCase();
  const found = choices.filter((c) => `${c.label} ${c.hint ?? ""}`.toLowerCase().includes(needle));
  const custom = allowCustom && needle && !choices.some((c) => c.key.toLowerCase() === needle);
  const current = choices.find((c) => c.key === value);
  const pick = (key: string) => {
    onSelect(key);
    setOpen(false);
    setQuery("");
  };
  return (
    <div className={cn("flex min-w-0 flex-col gap-1", className)}>
      <span className="text-caption text-muted-foreground">{label}</span>
      <PropertyPicker
        open={open}
        onOpenChange={(next) => { setOpen(next); if (!next) setQuery(""); }}
        searchable
        searchPlaceholder={t(($) => $.workflow.search)}
        onSearchChange={setQuery}
        header={header}
        width={width}
        align="start"
        triggerRender={
          <button type="button" aria-label={label} className="flex h-9 w-full items-center gap-2 rounded-md border border-input bg-background px-3 text-left text-body hover:bg-accent/30" />
        }
        trigger={
          <>
            {current?.icon}
            <span className="min-w-0 flex-1 truncate">{current?.label ?? value}</span>
            <ChevronDown aria-hidden="true" className="size-4 shrink-0 text-muted-foreground" />
          </>
        }
      >
        {found.map((c) => (
          <PickerItem key={c.key} selected={c.key === value} onClick={() => pick(c.key)}>
            {c.icon}
            <span className="min-w-0 flex-1">
              <span className="block truncate">{c.label}</span>
              {c.hint && <span className="block truncate text-caption text-muted-foreground">{c.hint}</span>}
            </span>
          </PickerItem>
        ))}
        {custom && (
          <PickerItem selected={false} onClick={() => pick(query.trim())}>
            {t(($) => $.workflow.use_custom, { value: query.trim() })}
          </PickerItem>
        )}
        {!custom && found.length === 0 && <p className="px-3 py-2 text-caption text-muted-foreground">{t(($) => $.workflow.no_match)}</p>}
      </PropertyPicker>
    </div>
  );
}
