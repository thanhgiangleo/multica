import type zbs from "../locales/en/zbs.json";

// zbs: the fork's namespace joins I18nResources by declaration merging.
declare global {
  interface I18nResources {
    zbs: typeof zbs;
  }
}

export {};
