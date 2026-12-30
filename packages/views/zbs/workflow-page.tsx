"use client";

import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { api } from "@multica/core/api";
import { useWorkspaceId } from "@multica/core/hooks";
import { issueRouteRef, useWorkspacePaths } from "@multica/core/paths";
import { projectListOptions } from "@multica/core/projects/queries";
import type { Issue } from "@multica/core/types";
import { agentListOptions, memberListOptions } from "@multica/core/workspace/queries";
import { workflowOptions, workflowProjectsOptions, workflowTaskModelsOptions } from "@multica/core/zbs";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@multica/ui/components/ui/tabs";
import { cn } from "@multica/ui/lib/utils";
import { useT } from "../i18n";
import { StatusIcon } from "../issues/components/status-icon";
import { PageHeader } from "../layout/page-header";
import { AppLink } from "../navigation";
import { StageStrip, WorkflowActivity } from "./workflow-activity";
import { WorkflowAudit } from "./workflow-audit";
import { buildActivity, durationSeconds, formatDuration, inputUsage, taskState, tokens, waitingOn } from "./workflow-model";
import { Picker } from "./workflow-pickers";
import { WorkflowSetup } from "./workflow-setup";

type Filter = "all" | "active" | "review" | "done";

function matches(issue: Issue, filter: Filter) {
  if (filter === "all") return true;
  if (filter === "review") return issue.status === "in_review";
  if (filter === "done") return issue.status_category === "done" || issue.status === "done";
  return issue.status !== "in_review" && (issue.status_category === "started" || issue.status === "in_progress");
}

export function WorkflowPage() {
  const { t } = useT("zbs");
  const workspace = useWorkspaceId();
  const paths = useWorkspacePaths();
  const [projectChoice, setProject] = useState("");
  const [issueChoice, setIssue] = useState("");
  const [filter, setFilter] = useState<Filter>("all");
  // Defining a workflow belongs to a project; reading what happened belongs to an issue.
  const [tab, setTab] = useState("activity");
  const [view, setView] = useState<"runs" | "setup">("runs");
  const [now, setNow] = useState(() => Date.now());

  const enabled = useQuery(workflowProjectsOptions(workspace)).data ?? [];
  const projects = (useQuery(projectListOptions(workspace)).data ?? []).filter((p) => enabled.includes(p.id));
  const project = projectChoice || projects[0]?.id || "";
  const issues = useQuery({
    queryKey: ["zbs-workflow-issues", workspace, project],
    queryFn: () => api.listIssues({ project_id: project, limit: 100, sort_by: "updated_at", sort_direction: "desc" }),
    enabled: Boolean(project),
  }).data?.issues ?? [];
  // Open on something that has a story to tell: work under way, else under review, else finished.
  const first = (["active", "review", "done", "all"] as const).map((f) => issues.find((i) => matches(i, f))).find(Boolean);
  const issue = issues.find((i) => i.id === issueChoice) ?? first;
  const issueId = issue?.id ?? "";
  const runsQuery = useQuery({
    queryKey: ["zbs-workflow-tasks", workspace, issueId],
    queryFn: () => api.listTasksByIssue(issueId),
    enabled: Boolean(issueId),
    refetchInterval: (query) =>
      query.state.data?.some((x) => ["queued", "running"].includes(taskState(x.status))) ? 3_000 : 15_000,
  });
  const runs = [...(runsQuery.data ?? [])].sort((a, b) => a.created_at.localeCompare(b.created_at));
  const timeline = useQuery({
    queryKey: ["zbs-workflow-timeline", workspace, issueId],
    queryFn: () => api.listTimeline(issueId),
    enabled: Boolean(issueId),
    refetchInterval: 5_000,
  }).data ?? [];
  const asked = new Map(
    (useQuery({ ...workflowTaskModelsOptions(workspace, issueId), refetchInterval: 5_000 }).data ?? []).map((x) => [x.task_id, x]),
  );
  const workflow = useQuery(workflowOptions(workspace, project));
  const agents = useQuery(agentListOptions(workspace)).data ?? [];
  const members = useQuery(memberListOptions(workspace)).data ?? [];
  const agentName = (id: string) => agents.find((a) => a.id === id)?.name ?? id.slice(0, 8);
  const memberName = (id: string) => members.find((m) => m.user_id === id)?.name ?? id.slice(0, 8);
  const steps = workflow.data?.versions[0]?.steps ?? [];
  const running = runs.some((x) => taskState(x.status) === "running");
  const events = buildActivity(runs, timeline);

  const waiting = issue ? waitingOn(issue.status, timeline) : null;
  const showTarget = () => {
    setTab("activity");
    // Wait for the activity tab to render before scrolling to the comment.
    requestAnimationFrame(() => document.getElementById(`zbs-activity-${waiting?.target}`)?.scrollIntoView({ block: "center" }));
  };

  useEffect(() => {
    if (!running) return;
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, [running]);

  const filterLabel: Record<Filter, string> = {
    all: t(($) => $.workflow.filter_all), active: t(($) => $.workflow.filter_active),
    review: t(($) => $.workflow.filter_review), done: t(($) => $.workflow.filter_done),
  };
  const stats = [
    { label: t(($) => $.workflow.agent_runs), value: String(runs.length) },
    { label: t(($) => $.workflow.human_actions), value: String(events.filter((e) => e.kind === "human").length) },
    { label: t(($) => $.workflow.agent_time), value: formatDuration(runs.reduce((sum, x) => sum + durationSeconds(x, now), 0)) },
    { label: t(($) => $.workflow.input_tokens), value: t(($) => $.workflow.input_value, { total: inputUsage(runs).total.toLocaleString(), cached: inputUsage(runs).cachedPercent }) },
    { label: t(($) => $.workflow.output_tokens), value: runs.reduce((sum, x) => sum + tokens(x).output, 0).toLocaleString() },
  ];

  return (
    <div className="flex min-h-0 flex-1 flex-col bg-background">
      <PageHeader className="justify-between gap-3">
        <h1 className="text-body font-semibold">{t(($) => $.workflow.title)}</h1>
        <div role="group" aria-label={t(($) => $.workflow.view)} className="flex h-8 items-center gap-1 rounded-md border bg-muted p-1">
          {(["runs", "setup"] as const).map((key) => (
            <button
              key={key}
              type="button"
              aria-pressed={view === key}
              onClick={() => setView(key)}
              className={cn("h-full rounded-sm px-3 text-caption font-medium", view === key && "bg-card shadow-surface")}
            >
              {key === "runs" ? t(($) => $.workflow.view_runs) : t(($) => $.workflow.tab_setup)}
            </button>
          ))}
        </div>
      </PageHeader>
      <div className="min-h-0 flex-1 space-y-4 overflow-y-auto p-4">
        <div className="flex flex-wrap items-end gap-3">
          <Picker
            label={t(($) => $.workflow.project)}
            className="w-64"
            value={project}
            choices={projects.map((p) => ({ key: p.id, label: p.title }))}
            onSelect={(id) => { setProject(id); setIssue(""); }}
          />
          {view === "runs" && (
            <>
              <Picker
                label={t(($) => $.workflow.issue)}
                className="min-w-64 max-w-3xl flex-1"
                width="w-[32rem]"
                value={issueId}
                choices={issues.filter((i) => matches(i, filter) || i.id === issueId).map((i) => ({
                  key: i.id,
                  label: `${i.identifier} · ${i.title}`,
                  hint: `${i.status} · ${new Date(i.updated_at).toLocaleString()}`,
                  icon: <StatusIcon status={i.status} category={i.status_category} className="size-4 shrink-0" />,
                }))}
                onSelect={setIssue}
              />
              <div role="group" aria-label={t(($) => $.workflow.filter)} className="flex h-9 items-center gap-1 rounded-md border bg-muted p-1">
                {(Object.keys(filterLabel) as Filter[]).map((key) => (
                  <button
                    key={key}
                    type="button"
                    aria-pressed={filter === key}
                    disabled={key !== "all" && !issues.some((i) => matches(i, key))}
                    onClick={() => { setFilter(key); setIssue(issues.find((i) => matches(i, key))?.id ?? ""); }}
                    className={cn("h-full rounded-sm px-3 text-caption font-medium disabled:opacity-40", filter === key && "bg-card shadow-surface")}
                  >
                    {filterLabel[key]}
                  </button>
                ))}
              </div>
            </>
          )}
        </div>
        {projects.length === 0 && <p className="text-muted-foreground">{t(($) => $.workflow.no_projects)}</p>}
        {(workflow.isError || runsQuery.isError) && <p role="alert" className="text-destructive">{t(($) => $.workflow.load_failed)}</p>}
        {view === "runs" && issue && (
          <section className="space-y-3 rounded-2xl border bg-card p-4 shadow-surface" aria-label={issue.identifier}>
            <div className="flex flex-wrap items-center gap-2">
              <StatusIcon status={issue.status} category={issue.status_category} className="size-4 shrink-0" />
              <AppLink href={paths.issueDetail(issueRouteRef(issue))} className="min-w-0 truncate text-body font-semibold hover:underline">
                {issue.identifier} · {issue.title}
              </AppLink>
              {running && (
                <span className="flex items-center gap-1 rounded-full bg-info-soft px-2 text-caption font-semibold text-info">
                  <span aria-hidden="true" className="size-2 rounded-full bg-info motion-safe:animate-pulse" />
                  {t(($) => $.workflow.running)}
                </span>
              )}
            </div>
            <dl className="flex flex-wrap gap-x-8 gap-y-1">
              {stats.map((s) => (
                <div key={s.label}>
                  <dt className="text-caption text-muted-foreground">{s.label}</dt>
                  <dd className="font-mono text-body font-semibold tabular-nums">{s.value}</dd>
                </div>
              ))}
            </dl>
            {waiting && (
              <button
                type="button"
                onClick={showTarget}
                className={cn(
                  "flex w-full items-center gap-3 rounded-md border px-3 py-2 text-left",
                  waiting.approval ? "border-warning bg-warning-soft" : "border-destructive bg-destructive-soft",
                )}
              >
                <span className={cn("shrink-0 text-body font-semibold", waiting.approval ? "text-warning" : "text-destructive")}>
                  {waiting.who
                    ? t(($) => $.workflow.waiting_on, { who: waiting.who })
                    : waiting.approval ? t(($) => $.workflow.waiting_approval) : t(($) => $.workflow.waiting_blocked)}
                </span>
                <span className="line-clamp-2 min-w-0 flex-1 text-body">{waiting.what || t(($) => $.workflow.waiting_see)}</span>
                <span className="shrink-0 text-caption text-muted-foreground">
                  {waiting.at && `${new Date(waiting.at).toLocaleString()} · `}{t(($) => $.workflow.waiting_go)}
                </span>
              </button>
            )}
            {steps.length > 0 && (
              <div className="space-y-1">
                <StageStrip steps={steps} runs={runs} />
                <p className="text-caption text-muted-foreground">{t(($) => $.workflow.tracked_hint)}</p>
              </div>
            )}
          </section>
        )}
        {view === "setup" ? (
          project && (
            <WorkflowSetup
              key={project} workspace={workspace} project={project} workflow={workflow.data} runs={runs}
              agents={agents} agentName={agentName} memberName={memberName}
            />
          )
        ) : (
          <Tabs value={tab} onValueChange={(value) => setTab(String(value))}>
            <TabsList>
              <TabsTrigger value="activity">{t(($) => $.workflow.tab_activity)}</TabsTrigger>
              <TabsTrigger value="audit">{t(($) => $.workflow.audit)}</TabsTrigger>
            </TabsList>
            <TabsContent value="activity" className="pt-3">
              <WorkflowActivity events={events} steps={steps} asked={asked} agentName={agentName} memberName={memberName} now={now} />
            </TabsContent>
            <TabsContent value="audit" className="pt-3">
              <WorkflowAudit runs={runs} asked={asked} agentName={agentName} issueName={issue?.identifier ?? issueId} now={now} />
            </TabsContent>
          </Tabs>
        )}
      </div>
    </div>
  );
}
