// @vitest-environment jsdom

// Adapter wiring for Zalo. Shared guest-access behavior is covered in
// channel-guests.test.tsx.
import { describe, it, expect, beforeEach, vi } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { I18nProvider } from "@multica/core/i18n/react";
import enCommon from "../locales/en/common.json";
import enZbs from "../locales/en/zbs.json";

const api = vi.hoisted(() => ({
  listZaloGuestInvites: vi.fn(),
  listZaloGuests: vi.fn(),
  createZaloGuestInvite: vi.fn(),
  revokeZaloGuestInvite: vi.fn(),
  revokeZaloGuest: vi.fn(),
  setZaloShareLink: vi.fn(),
}));

vi.mock("@multica/core/hooks", () => ({ useWorkspaceId: () => "workspace-1" }));
// Patch the real zbsApi object: zbs query options call it through an
// internal import, which a replaced export would not reach.
vi.mock("@multica/core/zbs", async (importOriginal) => {
  const mod = await importOriginal<typeof import("@multica/core/zbs")>();
  Object.assign(mod.zbsApi, api);
  return mod;
});
vi.mock("sonner", () => ({ toast: { success: vi.fn(), error: vi.fn() } }));

import { toast } from "sonner";
import { ZaloGuests } from "./zalo-guests";

function renderGuests(props: { shareLink?: string } = {}) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <I18nProvider locale="en" resources={{ en: { common: enCommon, zbs: enZbs } }}>
        <ZaloGuests installationId="inst-1" guestsAllowed {...props} />
      </I18nProvider>
    </QueryClientProvider>,
  );
}

const code = "a".repeat(43);
const z = enZbs.guests.zalo;

describe("ZaloGuests", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    api.listZaloGuestInvites.mockResolvedValue([]);
    api.listZaloGuests.mockResolvedValue([]);
  });

  it("shows the once-only code and copies the /pair command", async () => {
    api.createZaloGuestInvite.mockResolvedValue({
      invite: { id: "invite-1", alias: "Lan", issued_by_user_id: "u", created_at: "", expires_at: "", consumed_at: null, revoked_at: null },
      code,
    });
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    renderGuests();
    await user.type(screen.getByLabelText(z.guest_alias), " Lan ");
    await user.click(screen.getByRole("button", { name: z.guest_create }));
    expect(api.createZaloGuestInvite).toHaveBeenCalledWith("workspace-1", "inst-1", "Lan");
    expect((await screen.findByTestId("zalo-guest-code")).textContent).toBe(code);
    expect(screen.getByText(z.guest_pair_instruction)).toBeTruthy();
    await user.click(screen.getByRole("button", { name: z.guest_copy_command }));
    expect(writeText).toHaveBeenCalledWith(`/pair ${code}`);
  });

  it("revokes a guest only after confirmation and refetches guests", async () => {
    api.listZaloGuests.mockResolvedValue([
      { shadow_user_id: "shadow-1", zalo_user_id: "7", grant_generation: 1, alias: "Lan", zalo_display_name: "", granted_at: "", revoked_at: null },
    ]);
    api.revokeZaloGuest.mockResolvedValue(undefined);
    const user = userEvent.setup();
    renderGuests();
    await user.click(await screen.findByRole("button", { name: z.guest_revoke_label.replace("{{alias}}", "Lan") }));
    expect(api.revokeZaloGuest).not.toHaveBeenCalled();
    await user.click(await screen.findByRole("button", { name: z.guest_revoke }));
    await waitFor(() => expect(api.revokeZaloGuest).toHaveBeenCalledWith("workspace-1", "inst-1", "shadow-1"));
    await waitFor(() => expect(api.listZaloGuests).toHaveBeenCalledTimes(2));
  });

  describe("bot chat link", () => {
    const link = "https://zalo.me/1315703618739965442";
    const issued = {
      invite: { id: "invite-1", alias: "Lan", issued_by_user_id: "u", created_at: "", expires_at: "", consumed_at: null, revoked_at: null },
      code,
    };

    async function issueInvite(user: ReturnType<typeof userEvent.setup>) {
      await user.type(screen.getByLabelText(z.guest_alias), "Lan");
      await user.click(screen.getByRole("button", { name: z.guest_create }));
      await screen.findByTestId("zalo-guest-code");
    }

    function stubClipboard() {
      const writeText = vi.fn().mockResolvedValue(undefined);
      Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
      return writeText;
    }

    it("copies a ready-to-paste invitation holding the bot link and the pair command", async () => {
      api.createZaloGuestInvite.mockResolvedValue(issued);
      // userEvent.setup() installs its own clipboard stub, so ours goes in after it.
      const user = userEvent.setup();
      const writeText = stubClipboard();
      renderGuests({ shareLink: link });
      await issueInvite(user);
      expect(screen.getByText(z.guest_pair_instruction_with_link)).toBeTruthy();
      await user.click(screen.getByRole("button", { name: z.guest_copy_invitation }));
      expect(writeText).toHaveBeenCalledWith(z.guest_invitation_with_link.replace("{{link}}", link).replace("{{code}}", code));
      await user.click(screen.getByRole("button", { name: z.guest_copy_link }));
      expect(writeText).toHaveBeenLastCalledWith(link);
    });

    it("falls back to a link-less invitation and offers no link button when none is saved", async () => {
      api.createZaloGuestInvite.mockResolvedValue(issued);
      // userEvent.setup() installs its own clipboard stub, so ours goes in after it.
      const user = userEvent.setup();
      const writeText = stubClipboard();
      renderGuests();
      await issueInvite(user);
      expect(screen.getByText(z.guest_pair_instruction)).toBeTruthy();
      expect(screen.queryByRole("button", { name: z.guest_copy_link })).toBeNull();
      await user.click(screen.getByRole("button", { name: z.guest_copy_invitation }));
      expect(writeText).toHaveBeenCalledWith(z.guest_invitation_without_link.replace("{{code}}", code));
    });

    it("explains where to get the link in a tooltip instead of a permanent paragraph", async () => {
      const user = userEvent.setup();
      renderGuests();
      expect(screen.queryByText(z.guest_link_hint)).toBeNull();
      await user.hover(screen.getByRole("button", { name: z.guest_link_help_label }));
      expect(await screen.findByText(z.guest_link_hint)).toBeTruthy();
    });

    it("saves the link the owner typed and keeps Save disabled until it changes", async () => {
      api.setZaloShareLink.mockResolvedValue({ id: "inst-1", share_link: "https://zalo.me/999" });
      const user = userEvent.setup();
      renderGuests({ shareLink: link });
      const field = screen.getByLabelText(z.guest_link_label) as HTMLInputElement;
      expect(field.value).toBe(link);
      const save = screen.getByRole("button", { name: z.guest_link_save }) as HTMLButtonElement;
      expect(save.disabled).toBe(true);
      await user.clear(field);
      await user.type(field, " https://zalo.me/999 ");
      expect(save.disabled).toBe(false);
      await user.click(save);
      expect(api.setZaloShareLink).toHaveBeenCalledWith("workspace-1", "inst-1", "https://zalo.me/999");
      await waitFor(() => expect(toast.success).toHaveBeenCalledWith(z.guest_link_saved));
    });

    it("clears the link when the owner empties the field", async () => {
      api.setZaloShareLink.mockResolvedValue({ id: "inst-1", share_link: "" });
      const user = userEvent.setup();
      renderGuests({ shareLink: link });
      await user.clear(screen.getByLabelText(z.guest_link_label));
      await user.click(screen.getByRole("button", { name: z.guest_link_save }));
      expect(api.setZaloShareLink).toHaveBeenCalledWith("workspace-1", "inst-1", "");
    });

    it("shows the server's reason when the link is rejected", async () => {
      api.setZaloShareLink.mockRejectedValue(new Error("share link must look like https://zalo.me/<bot id>"));
      const user = userEvent.setup();
      renderGuests();
      await user.type(screen.getByLabelText(z.guest_link_label), "https://example.com/x");
      await user.click(screen.getByRole("button", { name: z.guest_link_save }));
      await waitFor(() => expect(toast.error).toHaveBeenCalledWith("share link must look like https://zalo.me/<bot id>"));
    });
  });
});
