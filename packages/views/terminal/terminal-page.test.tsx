import { screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { renderWithI18n } from "../test/i18n";
import { TerminalPage } from "./terminal-page";

const member = vi.hoisted(() => ({
  role: "owner" as "owner" | "admin" | "member" | "guest" | null,
  isLoading: false,
}));

vi.mock("@multica/core/paths", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@multica/core/paths")>()),
  useCurrentWorkspace: () => ({ id: "ws-1" }),
}));
vi.mock("@multica/core/permissions", () => ({ useCurrentMember: () => member }));
vi.mock("../settings/components/terminal-tab", () => ({ TerminalTab: () => <div>TerminalTab</div> }));
vi.mock("../layout/page-header", () => ({
  PageHeader: ({ children }: { children: React.ReactNode }) => <header>{children}</header>,
}));

describe("TerminalPage", () => {
  it("shows the terminal to the owner", () => {
    member.role = "owner";
    member.isLoading = false;
    renderWithI18n(<TerminalPage />);
    expect(screen.getByText("TerminalTab")).toBeInTheDocument();
  });

  it.each(["admin", "member", "guest", null] as const)("blocks %s", (role) => {
    member.role = role;
    member.isLoading = false;
    renderWithI18n(<TerminalPage />);
    expect(screen.queryByText("TerminalTab")).not.toBeInTheDocument();
    expect(screen.getByRole("alert")).toHaveTextContent("Only the workspace owner");
  });

  it("renders nothing sensitive while the role loads", () => {
    member.role = null;
    member.isLoading = true;
    renderWithI18n(<TerminalPage />);
    expect(screen.queryByText("TerminalTab")).not.toBeInTheDocument();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });
});
