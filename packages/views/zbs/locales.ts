import type { LocaleResources, SupportedLocale } from "@multica/core/i18n";
import "./i18n-types";
import en from "../locales/en/zbs.json";
import fr from "../locales/fr/zbs.json";
import ja from "../locales/ja/zbs.json";
import ko from "../locales/ko/zbs.json";
import zhHans from "../locales/zh-Hans/zbs.json";
import zhHant from "../locales/zh-Hant/zbs.json";

// Upstream also ships ru/es; the fork has no translations for them yet, so those
// locales fall back to English for the `zbs` namespace.
const ZBS: Record<SupportedLocale, Record<string, unknown>> = {
  en, fr, ja, ko, "zh-Hans": zhHans, "zh-Hant": zhHant, ru: en, es: en,
};

/** zbs: adds the fork's `zbs` namespace to the shared resource bundle. */
export function addZbsResources(resources: Record<SupportedLocale, LocaleResources>): void {
  for (const locale of Object.keys(resources) as SupportedLocale[]) {
    resources[locale].zbs = ZBS[locale];
  }
}
