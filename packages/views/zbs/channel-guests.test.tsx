// @vitest-environment jsdom

// Canonical suite for the shared guest-access UI. Channel wrappers
// (telegram-guests.test.tsx, zalo-guests.test.tsx) only cover their adapter
// wiring and channel-specific copy actions.
import { describe, it, expect, beforeEach, vi } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { UseMutationResult } from "@tanstack/react-query";
import { I18nProvider } from "@multica/core/i18n/react";
import { ApiError } from "@multica/core/api";
import enCommon from "../locales/en/common.json";
import enZbs from "../locales/en/zbs.json";

const toastError = vi.hoisted(() => vi.fn());
vi.mock("sonner", () => ({ toast: { success: vi.fn(), error: toastError } }));

import {
  ChannelGuests,
  guestInviteIsOpen,
  normalizeGuestAlias,
  type ChannelGuestInviteRow,
  type ChannelGuestIssuedInvite,
  type ChannelGuestRow,
  type ChannelGuestsAdapter,
} from "./channel-guests";

type Issued = ChannelGuestIssuedInvite & { deep_link: string };

const createAsync = vi.fn<(alias: string) => Promise<Issued>>();
const createReset = vi.fn();
const invitesRef: { current: ChannelGuestInviteRow[] } = { current: [] };

function mutation<T>(mutateAsync: (v: string) => Promise<T>, reset = vi.fn()) {
  return { mutateAsync, reset, isPending: false } as unknown as UseMutationResult<T, Error, string>;
}

const adapter: ChannelGuestsAdapter<ChannelGuestInviteRow, ChannelGuestRow, Issued> = {
  channel: "telegram",
  useInvites: () => ({ data: invitesRef.current, isError: false }),
  useGuests: () => ({ data: [], isError: false }),
  useCreateInvite: () => mutation(createAsync, createReset),
  useRevokeInvite: () => mutation(vi.fn().mockResolvedValue(undefined)),
  useRevokeGuest: () => mutation(vi.fn().mockResolvedValue(undefined)),
  isIssuedUsable: (issued) => !!issued.code && !!issued.invite.id,
  guestDetail: () => "",
};

function renderGuests({ guestsAllowed = true }: { guestsAllowed?: boolean } = {}) {
  return render(
    <I18nProvider locale="en" resources={{ en: { common: enCommon, zbs: enZbs } }}>
      <ChannelGuests
        wsId="workspace-1"
        installationId="inst-1"
        guestsAllowed={guestsAllowed}
        adapter={adapter}
        copyActions={(issued) => [{ label: "Copy it", value: issued.code }]}
      />
    </I18nProvider>,
  );
}

const issued = (code: string): Issued => ({ invite: { id: `invite-${code}` }, code, deep_link: "" });
const t = enZbs.guests.telegram;

describe("ChannelGuests", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    invitesRef.current = [];
  });

  it("requires a non-blank alias before an invite can be created", async () => {
    const user = userEvent.setup();
    renderGuests();
    const create = screen.getByRole("button", { name: t.guest_create });
    expect(create).toBeDisabled();
    await user.type(screen.getByLabelText(t.guest_alias), "   ");
    expect(create).toBeDisabled();
    await user.click(create);
    expect(createAsync).not.toHaveBeenCalled();
  });

  it("accepts 80 code points (not UTF-16 units) and explains the limit", async () => {
    const user = userEvent.setup();
    renderGuests();
    const input = screen.getByLabelText(t.guest_alias);
    const create = screen.getByRole("button", { name: t.guest_create });
    expect(create).toHaveAccessibleDescription(t.guest_alias_hint);
    await user.type(input, "😀".repeat(80));
    expect(create).toBeEnabled();
    expect(input).not.toHaveAttribute("aria-invalid");
    await user.type(input, "😀");
    expect(create).toBeDisabled();
    expect(input).toHaveAttribute("aria-invalid", "true");
  });

  it("drops the one-time code only after an explicit close and keeps it out of the mutation", async () => {
    createAsync.mockResolvedValueOnce(issued("first-code"));
    const user = userEvent.setup();
    renderGuests();
    await user.type(screen.getByLabelText(t.guest_alias), "Lan");
    await user.click(screen.getByRole("button", { name: t.guest_create }));
    expect(await screen.findByTestId("telegram-guest-code")).toHaveTextContent("first-code");
    expect(createReset).toHaveBeenCalled();
    expect(screen.getByLabelText(t.guest_alias)).toHaveValue("");

    // An outside click must not silently discard the code.
    await user.click(document.body);
    expect(screen.getByTestId("telegram-guest-code")).toBeInTheDocument();

    // Escape before copying asks for confirmation instead of discarding.
    await user.keyboard("{Escape}");
    expect(screen.getByTestId("telegram-guest-code")).toBeInTheDocument();
    expect(screen.getByRole("alert")).toHaveTextContent(t.guest_code_discard_warning);
    await user.click(screen.getByRole("button", { name: t.guest_code_back }));
    expect(screen.queryByText(t.guest_code_discard_warning)).toBeNull();

    await user.click(screen.getByRole("button", { name: t.guest_code_done }));
    await user.click(screen.getByRole("button", { name: t.guest_code_discard }));
    await waitFor(() => expect(screen.queryByTestId("telegram-guest-code")).toBeNull());
    expect(screen.queryByText("first-code")).toBeNull();
  });

  it("closes directly with Done once the code was copied", async () => {
    createAsync.mockResolvedValueOnce(issued("copied-code"));
    const writeText = vi.fn().mockResolvedValue(undefined);
    const user = userEvent.setup();
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    renderGuests();
    await user.type(screen.getByLabelText(t.guest_alias), "Lan");
    await user.click(screen.getByRole("button", { name: t.guest_create }));
    await user.click(await screen.findByRole("button", { name: "Copy it" }));
    expect(writeText).toHaveBeenCalledWith("copied-code");
    await user.click(screen.getByRole("button", { name: t.guest_code_done }));
    await waitFor(() => expect(screen.queryByTestId("telegram-guest-code")).toBeNull());
  });

  it("shows an error and no code dialog when the issued invite is malformed", async () => {
    createAsync.mockResolvedValueOnce({ invite: { id: "" }, code: "", deep_link: "" });
    const user = userEvent.setup();
    renderGuests();
    await user.type(screen.getByLabelText(t.guest_alias), "Lan");
    await user.click(screen.getByRole("button", { name: t.guest_create }));
    await waitFor(() => expect(toastError).toHaveBeenCalledWith(t.guest_action_failed));
    expect(screen.queryByTestId("telegram-guest-code")).toBeNull();
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("surfaces the server error message when creation fails", async () => {
    createAsync.mockRejectedValueOnce(new Error("alias taken"));
    const user = userEvent.setup();
    renderGuests();
    await user.type(screen.getByLabelText(t.guest_alias), "Lan");
    await user.click(screen.getByRole("button", { name: t.guest_create }));
    await waitFor(() => expect(toastError).toHaveBeenCalledWith("alias taken"));
    expect(screen.queryByTestId("telegram-guest-code")).toBeNull();
  });

  it("blocks issuing but keeps revoke when the agent is not shared with the workspace", async () => {
    const future = new Date(Date.now() + 60_000).toISOString();
    invitesRef.current = [{ id: "d", alias: "Open", expires_at: future, consumed_at: null, revoked_at: null }];
    const user = userEvent.setup();
    renderGuests({ guestsAllowed: false });
    expect(screen.getByRole("note")).toHaveTextContent(t.guest_agent_not_shared);
    const input = screen.getByLabelText(t.guest_alias);
    const create = screen.getByRole("button", { name: t.guest_create });
    expect(input).toBeDisabled();
    expect(create).toBeDisabled();
    expect(create).toHaveAccessibleDescription(`${t.guest_agent_not_shared} ${t.guest_alias_hint}`);
    await user.click(create);
    expect(createAsync).not.toHaveBeenCalled();
    expect(screen.getByRole("button", { name: t.guest_revoke_label.replace("{{alias}}", "Open") })).toBeEnabled();
  });

  it("shows no notice and an enabled input when guests are allowed", () => {
    renderGuests();
    expect(screen.queryByRole("note")).toBeNull();
    expect(screen.getByLabelText(t.guest_alias)).toBeEnabled();
  });

  it("maps a 409 agent_not_shared_with_workspace refusal to the translated notice", async () => {
    createAsync.mockRejectedValueOnce(
      new ApiError("agent is not shared with the workspace", 409, "Conflict", { error: "agent is not shared with the workspace", code: "agent_not_shared_with_workspace" }),
    );
    const user = userEvent.setup();
    renderGuests();
    await user.type(screen.getByLabelText(t.guest_alias), "Lan");
    await user.click(screen.getByRole("button", { name: t.guest_create }));
    await waitFor(() => expect(toastError).toHaveBeenCalledWith(t.guest_agent_not_shared));
    expect(toastError).toHaveBeenCalledTimes(1);
    expect(screen.queryByTestId("telegram-guest-code")).toBeNull();
  });

  it("labels expired and revoked invites and offers revoke only for open ones", () => {
    const past = new Date(Date.now() - 60_000).toISOString();
    const future = new Date(Date.now() + 60_000).toISOString();
    invitesRef.current = [
      { id: "a", alias: "Expired", expires_at: past, consumed_at: null, revoked_at: null },
      { id: "b", alias: "Revoked", expires_at: future, consumed_at: null, revoked_at: past },
      { id: "c", alias: "Used", expires_at: future, consumed_at: past, revoked_at: null },
      { id: "d", alias: "Open", expires_at: future, consumed_at: null, revoked_at: null },
    ];
    renderGuests();
    expect(screen.getByText(`Expired · ${t.guest_expired}`)).toBeInTheDocument();
    expect(screen.getByText(`Revoked · ${t.guest_revoked}`)).toBeInTheDocument();
    expect(screen.getByText(`Used · ${t.guest_used}`)).toBeInTheDocument();
    expect(screen.getByText(`Open · ${t.guest_active}`)).toBeInTheDocument();
    // Each row's revoke button is named after its alias.
    expect(screen.getByRole("button", { name: t.guest_revoke_label.replace("{{alias}}", "Open") })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: t.guest_revoke_label.replace("{{alias}}", "Expired") })).toBeNull();
    expect(screen.queryByRole("button", { name: t.guest_revoke_label.replace("{{alias}}", "Revoked") })).toBeNull();
    expect(screen.queryByRole("button", { name: t.guest_revoke_label.replace("{{alias}}", "Used") })).toBeNull();
  });
});

describe("normalizeGuestAlias", () => {
  it("trims and counts code points like the server", () => {
    expect(normalizeGuestAlias("  Lan  ")).toBe("Lan");
    expect(normalizeGuestAlias("   ")).toBeNull();
    expect(normalizeGuestAlias("😀".repeat(80))).toBe("😀".repeat(80));
    expect(normalizeGuestAlias("😀".repeat(81))).toBeNull();
    expect(normalizeGuestAlias("a".repeat(81))).toBeNull();
  });
});

describe("guestInviteIsOpen", () => {
  const base = { id: "i", alias: "a", consumed_at: null, revoked_at: null };
  it("treats an unparseable or past expiry as closed", () => {
    expect(guestInviteIsOpen({ ...base, expires_at: "" }, 0)).toBe(false);
    expect(guestInviteIsOpen({ ...base, expires_at: "1970-01-01T00:00:00Z" }, 1)).toBe(false);
    expect(guestInviteIsOpen({ ...base, expires_at: "1970-01-01T00:00:01Z" }, 0)).toBe(true);
  });
});
