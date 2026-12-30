import { queryOptions } from "@tanstack/react-query";
import { z } from "zod";
import { api } from "../api";
import { parseWithFallback } from "../api/schema";

const schema = z.object({
  snapshot: z.object({
    measured_at: z.iso.datetime({ offset: true }),
    age_seconds: z.number(),
    incomplete: z.array(z.string()),
    targets: z.array(z.object({ label: z.string(), group: z.string(), owner: z.string().optional(), engine: z.string(), state: z.string(), signal: z.string().optional(), vpn_profile: z.boolean().optional().catch(undefined), runtime: z.string().optional().catch(undefined) })),
  }).nullable(),
});

export type VPNMonitorSnapshot = NonNullable<z.infer<typeof schema>["snapshot"]>;

export async function getVPNMonitor(workspace: string, signal?: AbortSignal) {
  const raw = await api.zbsRequest<unknown>(`/api/workspaces/${encodeURIComponent(workspace)}/zbs/vpn-monitor`, { signal });
  return parseWithFallback<z.infer<typeof schema>>(raw, schema, { snapshot: null }, {
    endpoint: "GET ZBS VPN monitor",
  });
}

/** The server answers only the configured owner, so success also means "show the entry". */
export function vpnMonitorOptions(workspace: string, user: string | undefined) {
  return queryOptions({
    queryKey: ["zbs-vpn-monitor", workspace, user],
    queryFn: ({ signal }) => getVPNMonitor(workspace, signal),
    enabled: Boolean(workspace && user),
    retry: false,
    staleTime: 30_000,
  });
}
