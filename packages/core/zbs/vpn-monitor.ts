import { z } from "zod";
import { api } from "../api";
import { parseWithFallback } from "../api/schema";

const schema = z.object({
  snapshot: z.object({
    measured_at: z.iso.datetime({ offset: true }),
    age_seconds: z.number(),
    incomplete: z.array(z.string()),
    targets: z.array(z.object({ label: z.string(), group: z.string(), engine: z.string(), state: z.string() })),
  }).nullable(),
});

export async function getVPNMonitor(workspace: string, project: string, signal: AbortSignal) {
  const raw = await api.zbsRequest<unknown>(
    `/api/workspaces/${encodeURIComponent(workspace)}/zbs/projects/${encodeURIComponent(project)}/vpn-monitor`,
    { signal },
  );
  return parseWithFallback<z.infer<typeof schema>>(raw, schema, { snapshot: null }, {
    endpoint: "GET ZBS VPN monitor",
  });
}
