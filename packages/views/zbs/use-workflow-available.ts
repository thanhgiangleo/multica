import { useQuery } from "@tanstack/react-query";
import { workflowProjectsOptions } from "@multica/core/zbs";

/** Whether this viewer gets the Flow rail entry: the server answers only listed accounts. */
export function useWorkflowAvailable(workspace: string | undefined) {
  return (useQuery({ ...workflowProjectsOptions(workspace ?? ""), retry: false }).data?.length ?? 0) > 0;
}
