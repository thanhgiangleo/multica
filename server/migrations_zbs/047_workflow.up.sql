-- zbs: per-project agent workflows. Every save appends a version, so the table is
-- its own change history; zbs_task_model records what each run was told to use.
CREATE TABLE IF NOT EXISTS zbs_workflow_version (
    workspace_id uuid NOT NULL,
    project_id uuid NOT NULL,
    version integer NOT NULL,
    steps jsonb NOT NULL,
    actor_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS zbs_task_model (
    workspace_id uuid NOT NULL,
    task_id uuid NOT NULL,
    issue_id uuid NOT NULL,
    project_id uuid NOT NULL,
    agent_id uuid NOT NULL,
    workflow_version integer NOT NULL,
    step_name text NOT NULL,
    default_model text NOT NULL,
    model text NOT NULL,
    thinking_level text NOT NULL,
    overridden boolean NOT NULL,
    claimed_at timestamptz NOT NULL DEFAULT now()
);
