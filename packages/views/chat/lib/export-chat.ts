import type { ChatMessage } from "@multica/core/types";

import { downloadBlob } from "../../editor/utils/mermaid-export";

const DEFAULT_LABELS = {
  user: "You",
  assistant: "Agent",
  noResponse: "No response.",
  failed: "Failed",
  attachments: "Attachments",
} as const;

export interface ChatExportLabels {
  /** Heading for the reader's own messages. */
  user: string;
  /** Heading fallback when the agent name is unknown. */
  assistant: string;
  noResponse: string;
  failed: string;
  attachments: string;
}

export interface ChatExportInput {
  session: { id: string; title: string };
  agentName?: string | null;
  messages: ChatMessage[];
  /** ISO timestamp shown in the file header; defaults to the current time. */
  exportedAt?: string;
  labels?: Partial<ChatExportLabels>;
}

function formatTimestamp(value: string | undefined | null): string | null {
  if (!value) return null;
  const parsed = Date.parse(value);
  return Number.isNaN(parsed) ? value : new Date(parsed).toISOString();
}

/**
 * Render a chat session as a self-contained Markdown transcript: a header with
 * the chat title, agent and export time, then one section per message in
 * server order. Message bodies keep their original Markdown; attachments are
 * appended as durable links so the file still points somewhere after the
 * short-lived download URLs expire.
 */
export function buildChatExportMarkdown({
  session,
  agentName,
  messages,
  exportedAt,
  labels,
}: ChatExportInput): string {
  const l: ChatExportLabels = { ...DEFAULT_LABELS, ...labels };
  const resolvedAgentName = agentName?.trim() || l.assistant;
  const title = session.title.trim() || "Chat";
  const lines: string[] = [`# ${title}`, ""];

  lines.push(`- **Agent:** ${resolvedAgentName}`);
  const exported = formatTimestamp(exportedAt ?? new Date().toISOString());
  if (exported) lines.push(`- **Exported:** ${exported}`);
  lines.push(`- **Session:** ${session.id}`, "", "---", "");

  for (const message of messages) {
    const role = message.role === "user" ? l.user : resolvedAgentName;
    const timestamp = formatTimestamp(message.created_at);
    lines.push(timestamp ? `## ${role} · ${timestamp}` : `## ${role}`, "");

    const content = message.content.trim();
    if (content) {
      lines.push(message.content.trimEnd(), "");
    } else if (message.message_kind === "no_response") {
      lines.push(`_${l.noResponse}_`, "");
    }

    if (message.failure_reason) {
      lines.push(`> ${l.failed}: ${message.failure_reason}`, "");
    }

    const attachments = message.attachments ?? [];
    if (attachments.length > 0) {
      lines.push(`### ${l.attachments}`, "");
      for (const attachment of attachments) {
        const url = attachment.markdown_url || attachment.download_url || attachment.url;
        const label = (attachment.filename || attachment.id).replace(/[[\]]/g, "\\$&");
        const isImage = attachment.content_type?.startsWith("image/");
        if (!url) {
          lines.push(`- ${label}`);
        } else if (isImage) {
          lines.push(`![${label}](${url})`);
        } else {
          lines.push(`- [${label}](${url})`);
        }
      }
      lines.push("");
    }
  }

  return `${lines.join("\n").trimEnd()}\n`;
}

/** Filesystem-safe stem for a downloaded transcript, unique per export day. */
export function chatExportFilename(
  session: { id: string; title: string },
  exportedAt?: string,
): string {
  const slug =
    session.title
      .trim()
      .toLowerCase()
      .normalize("NFKD")
      .replace(/[̀-ͯ]/g, "")
      .replace(/[^\p{L}\p{N}]+/gu, "-")
      .replace(/^-+|-+$/g, "")
      .slice(0, 60)
      .replace(/-+$/g, "") || `chat-${session.id.slice(0, 8)}`;
  const date = (formatTimestamp(exportedAt ?? new Date().toISOString()) ?? "").slice(0, 10);
  return date ? `${slug}-${date}.md` : `${slug}.md`;
}

/** Trigger the browser download of an already-rendered transcript. */
export function downloadChatExport(markdown: string, filename: string): void {
  downloadBlob(
    new Blob([markdown], { type: "text/markdown;charset=utf-8" }),
    filename,
  );
}
