CREATE TABLE IF NOT EXISTS zbs_agent_connection_request (
 id UUID PRIMARY KEY,
 agent_id UUID NOT NULL,
 runtime_id UUID NOT NULL,
 workspace_id UUID NOT NULL,
 initiator_id UUID NOT NULL,
 action TEXT NOT NULL CHECK (action IN ('check', 'recover')),
 status TEXT NOT NULL DEFAULT 'pending',
 steps JSONB NOT NULL DEFAULT '[]',
 code TEXT NOT NULL DEFAULT '',
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 expires_at TIMESTAMPTZ NOT NULL DEFAULT now() + interval '2 minutes'
);
