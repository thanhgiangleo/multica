// @vitest-environment node

import { describe, expect, it } from "vitest";
import type { ChatMessage } from "@multica/core/types";

import { buildChatExportMarkdown, chatExportFilename } from "./export-chat";

const session = { id: "session-1", title: "Deploy notes" };

function message(overrides: Partial<ChatMessage> = {}): ChatMessage {
  return {
    id: "message-1",
    chat_session_id: "session-1",
    role: "user",
    content: "hello",
    task_id: null,
    created_at: "2026-12-07T10:00:00Z",
    ...overrides,
  };
}

describe("buildChatExportMarkdown", () => {
  it("writes the chat header and one section per message in order", () => {
    const markdown = buildChatExportMarkdown({
      session,
      agentName: "Mika",
      exportedAt: "2026-12-08T04:30:00Z",
      messages: [
        message({ id: "m1", content: "Please deploy it." }),
        message({
          id: "m2",
          role: "assistant",
          content: "Deployed to **zbs2**.",
          created_at: "2026-12-07T10:01:00Z",
        }),
      ],
    });

    expect(markdown).toContain("# Deploy notes");
    expect(markdown).toContain("- **Agent:** Mika");
    expect(markdown).toContain("- **Exported:** 2026-12-08T04:30:00.000Z");
    expect(markdown).toContain("- **Session:** session-1");
    expect(markdown).toContain("## You · 2026-12-07T10:00:00.000Z\n\nPlease deploy it.");
    expect(markdown).toContain(
      "## Mika · 2026-12-07T10:01:00.000Z\n\nDeployed to **zbs2**.",
    );
    expect(markdown.indexOf("Please deploy it.")).toBeLessThan(
      markdown.indexOf("Deployed to"),
    );
  });

  it("uses localized role labels instead of the agent name when it is unknown", () => {
    const markdown = buildChatExportMarkdown({
      session,
      messages: [message({ role: "assistant", content: "hi" })],
      exportedAt: "2026-12-08T04:30:00Z",
      labels: { user: "Bạn", assistant: "Trợ lý" },
    });

    expect(markdown).toContain("## Trợ lý ·");
    expect(markdown).not.toContain("## Agent ·");
  });

  it("records a turn that produced no response", () => {
    const markdown = buildChatExportMarkdown({
      session,
      exportedAt: "2026-12-08T04:30:00Z",
      messages: [
        message({
          role: "assistant",
          content: "",
          message_kind: "no_response",
        }),
      ],
    });

    expect(markdown).toContain("_No response._");
  });

  it("marks failed replies without dropping their reported reason", () => {
    const markdown = buildChatExportMarkdown({
      session,
      exportedAt: "2026-12-08T04:30:00Z",
      messages: [message({ role: "assistant", content: "", failure_reason: "timeout" })],
    });

    expect(markdown).toContain("> Failed: timeout");
  });

  it("appends attachments with durable URLs, images inline", () => {
    const markdown = buildChatExportMarkdown({
      session,
      exportedAt: "2026-12-08T04:30:00Z",
      messages: [
        message({
          content: "see files",
          attachments: [
            {
              id: "att-1",
              workspace_id: "ws-1",
              issue_id: null,
              comment_id: null,
              chat_session_id: "session-1",
              chat_message_id: "m1",
              uploader_type: "user",
              uploader_id: "user-1",
              filename: "diagram.png",
              content_type: "image/png",
              size_bytes: 10,
              created_at: "2026-12-07T10:00:00Z",
              url: "/raw/att-1",
              download_url: "/api/attachments/att-1/signed-download",
              markdown_url: "/api/attachments/att-1/download",
            },
            {
              id: "att-2",
              workspace_id: "ws-1",
              issue_id: null,
              comment_id: null,
              chat_session_id: "session-1",
              chat_message_id: "m1",
              uploader_type: "user",
              uploader_id: "user-1",
              filename: "logs [1].txt",
              content_type: "text/plain",
              size_bytes: 10,
              created_at: "2026-12-07T10:00:00Z",
              url: "/raw/att-2",
              download_url: "/api/attachments/att-2/signed-download",
              markdown_url: "",
            },
          ],
        }),
      ],
    });

    expect(markdown).toContain("### Attachments");
    expect(markdown).toContain("![diagram.png](/api/attachments/att-1/download)");
    expect(markdown).toContain(
      "- [logs \\[1\\].txt](/api/attachments/att-2/signed-download)",
    );
  });
});

describe("chatExportFilename", () => {
  it("slugs the title, strips diacritics and stamps the export day", () => {
    expect(
      chatExportFilename(
        { id: "session-1", title: "Kiểm tra lỗi #42" },
        "2026-12-08T04:30:00Z",
      ),
    ).toBe("kiem-tra-loi-42-2026-12-08.md");
  });

  it("keeps non-Latin titles instead of dropping them", () => {
    expect(
      chatExportFilename({ id: "session-1", title: "部署记录" }, "2026-12-08T04:30:00Z"),
    ).toBe("部署记录-2026-12-08.md");
  });

  it("falls back to the session id when the title has no usable characters", () => {
    expect(
      chatExportFilename(
        { id: "abcdef12-3456-7890", title: "   " },
        "2026-12-08T04:30:00Z",
      ),
    ).toBe("chat-abcdef12-2026-12-08.md");
  });
});
