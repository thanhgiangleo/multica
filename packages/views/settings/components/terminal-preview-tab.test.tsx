import { fireEvent, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { renderWithI18n } from "../../test/i18n";
import { TerminalPreviewTab } from "./terminal-preview-tab";

vi.mock("@multica/core/paths", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@multica/core/paths")>()),
  useCurrentWorkspace: () => null,
}));

function run(command: string) {
  const input = screen.getByRole("textbox", { name: "Command" });
  fireEvent.change(input, { target: { value: command } });
  fireEvent.submit(input.closest("form")!);
}

describe("TerminalPreviewTab", () => {
  it("renders localized controls and output", () => {
    renderWithI18n(<TerminalPreviewTab />, { locale: "es" });
    const input = screen.getByRole("textbox", { name: "Comando" });
    fireEvent.change(input, { target: { value: "help" } });
    fireEvent.click(screen.getByRole("button", { name: "Ejecutar" }));
    expect(screen.getByRole("log")).toHaveTextContent("Comandos de demostración disponibles");
  });

  it.each([
    [" Help ", "Available demo commands: help, hostname, whoami, pwd, clear"],
    ["hostname", "zbs2-demo"],
    ["whoami", "demo-owner"],
    ["pwd", "/demo"],
    ["ssh zbs2", "Unsupported demo command"],
  ])("handles %s locally", (command, response) => {
    renderWithI18n(<TerminalPreviewTab />);
    run(command);
    expect(within(screen.getByRole("log")).getByText(response)).toBeInTheDocument();
  });

  it("clears history but keeps the welcome message", () => {
    renderWithI18n(<TerminalPreviewTab />);
    const log = screen.getByRole("log");
    expect(log).toHaveTextContent("Type help to begin");
    run("hostname");
    expect(log).not.toHaveTextContent("Type help to begin");
    run("clear");
    expect(screen.getByRole("log")).toHaveTextContent("Type help to begin");
    expect(screen.getByRole("log")).not.toHaveTextContent("zbs2-demo");
  });

  it("makes the scrollable output keyboard focusable", () => {
    renderWithI18n(<TerminalPreviewTab />);
    expect(screen.getByRole("log")).toHaveAttribute("tabindex", "0");
  });

  it("resets history and pending input", () => {
    renderWithI18n(<TerminalPreviewTab />);
    run("hostname");
    const input = screen.getByRole("textbox", { name: "Command" });
    fireEvent.change(input, { target: { value: "pwd" } });
    fireEvent.click(screen.getByRole("button", { name: "Reset session" }));
    expect(input).toHaveValue("");
    expect(screen.getByRole("log")).not.toHaveTextContent("zbs2-demo");
  });

  it("ignores blank input", () => {
    renderWithI18n(<TerminalPreviewTab />);
    run("   ");
    expect(screen.getByRole("button", { name: "Run" })).toBeDisabled();
    expect(screen.getByRole("log")).not.toHaveTextContent("Unsupported demo command");
  });

  it("keeps at most 200 history lines without splitting a command and response", () => {
    renderWithI18n(<TerminalPreviewTab />);
    run("hostname");
    for (let index = 0; index < 100; index += 1) run("pwd");
    const log = screen.getByRole("log");
    expect(within(log).queryByText("$ hostname")).not.toBeInTheDocument();
    expect(within(log).queryByText("zbs2-demo")).not.toBeInTheDocument();
    expect(within(log).getAllByText("$ pwd")).toHaveLength(100);
    expect(within(log).getAllByText("/demo")).toHaveLength(100);
    expect(log).not.toHaveTextContent("Type help to begin");
  });
});
