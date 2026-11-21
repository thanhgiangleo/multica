import { describe, expect, it } from "vitest";
import { resolveSettingsLocation } from "../settings/components/settings-navigation";

describe("zbs channel navigation", () => {
  it.each([
    ["tab=channels&integration=zalo"],
    ["tab=integrations&integration=zalo"],
    ["tab=zalo"],
  ])("opens the Zalo page from %s", (query) => {
    expect(resolveSettingsLocation(new URLSearchParams(query))).toEqual({ tab: "channels", section: null, integration: "zalo" });
  });
});
