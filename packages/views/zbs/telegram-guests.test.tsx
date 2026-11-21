// @vitest-environment jsdom

// Adapter wiring for Telegram. Shared guest-access behavior is covered in
// channel-guests.test.tsx.
import { describe, it, expect, beforeEach, vi } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { I18nProvider } from "@multica/core/i18n/react";
import enCommon from "../locales/en/common.json";
import enZbs from "../locales/en/zbs.json";

const api = vi.hoisted(() => ({
  listTelegramGuestInvites: vi.fn(),
  listTelegramGuests: vi.fn(),
  createTelegramGuestInvite: vi.fn(),
  revokeTelegramGuestInvite: vi.fn(),
  revokeTelegramGuest: vi.fn(),
}));
const toastError = vi.hoisted(() => vi.fn());

vi.mock("@multica/core/hooks", () => ({ useWorkspaceId: () => "workspace-1" }));
// Patch the real zbsApi object: zbs query options call it through an
// internal import, which a replaced export would not reach.
vi.mock("@multica/core/zbs", async (importOriginal) => {
  const mod = await importOriginal<typeof import("@multica/core/zbs")>();
  Object.assign(mod.zbsApi, api);
  return mod;
});
vi.mock("sonner", () => ({ toast: { success: vi.fn(), error: toastError } }));

import { TelegramGuests } from "./telegram-guests";

function renderGuests() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={qc}>
      <I18nProvider locale="en" resources={{ en: { common: enCommon, zbs: enZbs } }}>
        <TelegramGuests installationId="inst-1" guestsAllowed />
      </I18nProvider>
    </QueryClientProvider>,
  );
  return qc;
}

const code = "a".repeat(43);
const invite = { id: "invite-1", alias: "Lan", issued_by_user_id: "u", created_at: "", expires_at: "", consumed_at: null, revoked_at: null };
const t = enZbs.guests.telegram;

describe("TelegramGuests", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    api.listTelegramGuestInvites.mockResolvedValue([]);
    api.listTelegramGuests.mockResolvedValue([]);
  });

  it("shows the once-only code, copies the deep link and refetches invites", async () => {
    api.createTelegramGuestInvite.mockResolvedValue({ invite, code, deep_link: `https://t.me/bot?start=${code}` });
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    const qc = renderGuests();
    await waitFor(() => expect(api.listTelegramGuestInvites).toHaveBeenCalledTimes(1));
    await user.type(screen.getByLabelText(t.guest_alias), " Lan ");
    await user.click(screen.getByRole("button", { name: t.guest_create }));
    expect(api.createTelegramGuestInvite).toHaveBeenCalledWith("workspace-1", "inst-1", "Lan");
    expect(await screen.findByTestId("telegram-guest-code")).toHaveTextContent(code);
    await waitFor(() => expect(api.listTelegramGuestInvites).toHaveBeenCalledTimes(2));
    // The secret is never held by the query or mutation caches.
    expect(JSON.stringify(qc.getQueryCache().getAll().map((q) => q.state.data))).not.toContain(code);
    await waitFor(() => expect(qc.getMutationCache().getAll()).toHaveLength(0));
    await user.click(screen.getByRole("button", { name: t.guest_copy_link }));
    expect(writeText).toHaveBeenCalledWith(`https://t.me/bot?start=${code}`);
  });

  it("drops a shown code when the installation changes", async () => {
    api.createTelegramGuestInvite.mockResolvedValue({ invite, code, deep_link: `https://t.me/bot?start=${code}` });
    const user = userEvent.setup();
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const tree = (installationId: string) => (
      <QueryClientProvider client={qc}>
        <I18nProvider locale="en" resources={{ en: { common: enCommon, zbs: enZbs } }}>
          <TelegramGuests installationId={installationId} guestsAllowed />
        </I18nProvider>
      </QueryClientProvider>
    );
    const { rerender } = render(tree("inst-1"));
    await user.type(screen.getByLabelText(t.guest_alias), "Lan");
    await user.click(screen.getByRole("button", { name: t.guest_create }));
    expect(await screen.findByTestId("telegram-guest-code")).toHaveTextContent(code);
    rerender(tree("inst-2"));
    await waitFor(() => expect(screen.queryByTestId("telegram-guest-code")).toBeNull());
    expect(api.listTelegramGuestInvites).toHaveBeenCalledWith("workspace-1", "inst-2");
  });

  it("rejects an issued invite without a deep link", async () => {
    api.createTelegramGuestInvite.mockResolvedValue({ invite, code, deep_link: "" });
    const user = userEvent.setup();
    renderGuests();
    await user.type(screen.getByLabelText(t.guest_alias), "Lan");
    await user.click(screen.getByRole("button", { name: t.guest_create }));
    await waitFor(() => expect(toastError).toHaveBeenCalledWith(t.guest_action_failed));
    expect(screen.queryByTestId("telegram-guest-code")).toBeNull();
  });

  it("revokes a guest only after confirmation and refetches guests", async () => {
    api.listTelegramGuests.mockResolvedValue([
      { shadow_user_id: "shadow-1", telegram_user_id: "7", grant_generation: 1, alias: "Lan", telegram_display_name: "", granted_at: "", revoked_at: null },
    ]);
    api.revokeTelegramGuest.mockResolvedValue(undefined);
    const user = userEvent.setup();
    renderGuests();
    await user.click(await screen.findByRole("button", { name: t.guest_revoke_label.replace("{{alias}}", "Lan") }));
    expect(api.revokeTelegramGuest).not.toHaveBeenCalled();
    await user.click(await screen.findByRole("button", { name: t.guest_revoke }));
    await waitFor(() => expect(api.revokeTelegramGuest).toHaveBeenCalledWith("workspace-1", "inst-1", "shadow-1"));
    await waitFor(() => expect(api.listTelegramGuests).toHaveBeenCalledTimes(2));
  });
});
