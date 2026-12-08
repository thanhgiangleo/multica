"use client";

import { useCallback, useState } from "react";
import { toast } from "sonner";
import { api } from "@multica/core/api";
import { createLogger } from "@multica/core/logger";
import type { Agent, ChatSession } from "@multica/core/types";

import { useT } from "../../i18n";
import {
  buildChatExportMarkdown,
  chatExportFilename,
  downloadChatExport,
} from "../lib/export-chat";

const logger = createLogger("chat.export");

export interface ExportChatSession {
  (session: ChatSession, agent: Agent | null): Promise<void>;
}

/**
 * Downloads one chat session as a Markdown transcript. The export reuses the
 * legacy full-list endpoint so a session whose older pages were never loaded
 * in the client still exports completely.
 */
export function useExportChatSession(): {
  exportSession: ExportChatSession;
  isExporting: boolean;
} {
  const { t } = useT("chat");
  const [isExporting, setIsExporting] = useState(false);

  const exportSession = useCallback<ExportChatSession>(
    async (session, agent) => {
      setIsExporting(true);
      try {
        const messages = await api.listChatMessages(session.id);
        const exportedAt = new Date().toISOString();
        const markdown = buildChatExportMarkdown({
          session,
          agentName: agent?.name ?? null,
          messages,
          exportedAt,
          labels: {
            user: t(($) => $.header.export_you),
            assistant: t(($) => $.header.export_agent),
            noResponse: t(($) => $.header.export_no_response),
            failed: t(($) => $.header.export_failed_label),
            attachments: t(($) => $.header.export_attachments),
          },
        });
        downloadChatExport(markdown, chatExportFilename(session, exportedAt));
        logger.debug("chat.export wrote transcript", {
          sessionId: session.id,
          messages: messages.length,
        });
        toast.success(t(($) => $.header.export_success));
      } catch (error) {
        logger.warn("chat.export failed", { sessionId: session.id, error });
        toast.error(t(($) => $.header.export_failed));
      } finally {
        setIsExporting(false);
      }
    },
    [t],
  );

  return { exportSession, isExporting };
}
