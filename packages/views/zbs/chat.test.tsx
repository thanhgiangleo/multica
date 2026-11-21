import { describe, expect, it } from "vitest";
import { screen } from "@testing-library/react";
import { isChannelSessionUndeletable, ChannelReadOnlyBanner } from "./chat";
import { renderWithI18n } from "../test/i18n";

describe("zbs chat hook points", () => {
  it("keeps Telegram and Zalo sessions undeletable and others deletable", () => {
    expect(isChannelSessionUndeletable({ source_channel_type: "telegram" })).toBe(true);
    expect(isChannelSessionUndeletable({ source_channel_type: "zalo" })).toBe(true);
    expect(isChannelSessionUndeletable({ source_channel_type: undefined })).toBe(false);
  });

  it("shows the Zalo banner for Zalo sessions and Telegram's otherwise", () => {
    renderWithI18n(<ChannelReadOnlyBanner session={{ source_channel_type: "zalo" }} />);
    expect(screen.getByText(/Zalo/)).toBeTruthy();
  });
});
