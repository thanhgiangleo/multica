import { queryOptions } from "@tanstack/react-query";
import { z } from "zod";
import { api } from "../api";
import { parseWithFallback } from "../api/schema";

const step = z.object({
  kind: z.enum(["agent", "human", "script"]).catch("agent"),
  name: z.string(),
  note: z.string().catch(""),
  label: z.string().catch(""),
  return_label: z.string().catch(""),
  parallel: z.boolean().catch(false),
  agent_id: z.string().catch(""),
  model: z.string().catch(""),
  thinking_level: z.string().catch(""),
});
const workflow = z.object({
  versions: z.array(z.object({ version: z.number(), steps: z.array(step), actor_id: z.string(), created_at: z.string() })),
  can_edit: z.boolean().catch(false),
});
const taskModels = z.object({
  runs: z.array(z.object({
    task_id: z.string(),
    workflow_version: z.number(),
    step_name: z.string(),
    default_model: z.string(),
    model: z.string(),
    thinking_level: z.string(),
    overridden: z.boolean(),
    claimed_at: z.string(),
  })),
});

export type WorkflowStep = z.infer<typeof step>;
export type Workflow = z.infer<typeof workflow>;
export type WorkflowTaskModel = z.infer<typeof taskModels>["runs"][number];

const base = (workspace: string) => `/api/workspaces/${encodeURIComponent(workspace)}/zbs`;

export function workflowProjectsOptions(workspace: string) {
  return queryOptions({
    queryKey: ["zbs-workflow-projects", workspace],
    queryFn: async () => {
      const raw = await api.zbsRequest<unknown>(`${base(workspace)}/workflows`);
      return parseWithFallback<{ project_ids: string[] }>(raw, z.object({ project_ids: z.array(z.string()) }), { project_ids: [] }, {
        endpoint: "GET ZBS workflow projects",
      }).project_ids;
    },
    enabled: Boolean(workspace),
  });
}

export function workflowOptions(workspace: string, project: string) {
  return queryOptions({
    queryKey: ["zbs-workflow", workspace, project],
    queryFn: async () => {
      const raw = await api.zbsRequest<unknown>(`${base(workspace)}/workflows/${encodeURIComponent(project)}`);
      // A malformed response must not look like an empty workflow that could be saved over.
      const data = parseWithFallback<Workflow | null>(raw, workflow, null, { endpoint: "GET ZBS workflow" });
      if (!data) throw new Error("invalid workflow response");
      return data;
    },
    enabled: Boolean(workspace && project),
  });
}

export function workflowTaskModelsOptions(workspace: string, issue: string) {
  return queryOptions({
    queryKey: ["zbs-workflow-runs", workspace, issue],
    queryFn: async () => {
      const raw = await api.zbsRequest<unknown>(`${base(workspace)}/issues/${encodeURIComponent(issue)}/task-models`);
      return parseWithFallback<z.infer<typeof taskModels>>(raw, taskModels, { runs: [] }, { endpoint: "GET ZBS run models" }).runs;
    },
    enabled: Boolean(workspace && issue),
  });
}

export async function saveWorkflow(workspace: string, project: string, baseVersion: number, steps: WorkflowStep[]) {
  await api.zbsRequest(`${base(workspace)}/workflows/${encodeURIComponent(project)}`, {
    method: "PUT",
    body: JSON.stringify({ base_version: baseVersion, steps }),
  });
}
