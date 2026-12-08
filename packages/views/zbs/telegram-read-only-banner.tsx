"use client";

import { Eye } from "@multica/ui/icons";
import { useT } from "../i18n";

export function TelegramReadOnlyBanner() {
  const { t } = useT("zbs");

  return (
    <div className="mx-3 mb-2 flex items-start gap-2 rounded-md border border-border bg-muted/50 px-3 py-2 text-caption text-muted-foreground">
      <Eye className="mt-0.5 size-4 shrink-0" aria-hidden="true" />
      <span>{t(($) => $.chat.telegram_read_only.banner)}</span>
    </div>
  );
}
