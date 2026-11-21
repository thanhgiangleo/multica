import { Badge } from "@multica/ui/components/ui/badge";
import type { ChatSession } from "@multica/core/types";
import { useT } from "../i18n";
import { TelegramReadOnlyBanner } from "./telegram-read-only-banner";
import { ZaloReadOnlyBanner } from "./zalo-read-only-banner";

type ChannelSource = Pick<ChatSession, "source_channel_type">;

const CHANNEL_SOURCES = ["telegram", "zalo"] as const;

/** Channel sessions are archived, never hard-deleted (owner-visible history). */
export function isChannelSessionUndeletable(session: ChannelSource): boolean {
  return (CHANNEL_SOURCES as readonly string[]).includes(session.source_channel_type ?? "");
}

export function ChannelReadOnlyBanner({ session }: { session: ChannelSource | undefined }) {
  return session?.source_channel_type === "zalo" ? <ZaloReadOnlyBanner /> : <TelegramReadOnlyBanner />;
}

export function ChannelReadOnlyPill({ className }: { className?: string }) {
  const { t } = useT("zbs");
  return <span className={className}>{t(($) => $.chat.telegram_read_only.short_badge)}</span>;
}

export function ChannelSourceBadge({ session }: { session: ChannelSource & Pick<ChatSession, "read_only"> }) {
  const { t } = useT("zbs");
  const readOnly = session.read_only === true;
  if (session.source_channel_type === "zalo") {
    return (
      <Badge variant="secondary" className="mt-0.5 h-4 px-1.5 text-micro font-medium">
        {readOnly ? t(($) => $.chat.zalo_read_only.badge) : t(($) => $.chat.zalo_read_only.zalo_badge)}
      </Badge>
    );
  }
  if (session.source_channel_type === "telegram") {
    return (
      <Badge variant="secondary" className="mt-0.5 h-4 px-1.5 text-micro font-medium">
        {readOnly ? t(($) => $.chat.telegram_read_only.badge) : t(($) => $.chat.telegram_read_only.telegram_badge)}
      </Badge>
    );
  }
  return null;
}
