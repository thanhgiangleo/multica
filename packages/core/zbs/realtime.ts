import type { QueryClient } from "@tanstack/react-query";
import { zaloKeys } from "./zalo/queries";

/** Realtime handlers for fork events, spread into useRealtimeSync's map. */
export function zbsRealtimeHandlers(
  qc: QueryClient,
  getCurrentWsId: () => string | null | undefined,
): Record<string, () => void> {
  return {
    zalo_installation: () => {
      const wsId = getCurrentWsId();
      if (wsId) qc.invalidateQueries({ queryKey: zaloKeys.installations(wsId) });
    },
  };
}
