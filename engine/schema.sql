CREATE TABLE IF NOT EXISTS workflow_executions (
    id uuid PRIMARY KEY,
    name text NOT NULL,
    status text NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS task_executions (
    workflow_id uuid NOT NULL REFERENCES workflow_executions(id) ON DELETE CASCADE,
    task_key text NOT NULL,
    task_type text NOT NULL,
    input jsonb NOT NULL,
    status text NOT NULL CHECK (status IN ('blocked', 'ready', 'running', 'succeeded', 'failed')),
    PRIMARY KEY (workflow_id, task_key)
);

CREATE TABLE IF NOT EXISTS task_dependencies (
    workflow_id uuid NOT NULL,
    task_key text NOT NULL,
    depends_on text NOT NULL,
    PRIMARY KEY (workflow_id, task_key, depends_on),
    CHECK (task_key <> depends_on),
    FOREIGN KEY (workflow_id, task_key) REFERENCES task_executions(workflow_id, task_key) ON DELETE CASCADE,
    FOREIGN KEY (workflow_id, depends_on) REFERENCES task_executions(workflow_id, task_key) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS task_dependencies_dependents
    ON task_dependencies (workflow_id, depends_on);

ALTER TABLE task_executions ADD COLUMN IF NOT EXISTS redis_dispatch_after timestamptz
    NOT NULL DEFAULT '-infinity';

CREATE INDEX IF NOT EXISTS task_executions_dispatch
    ON task_executions (redis_dispatch_after, workflow_id, task_key) WHERE status = 'ready';

ALTER TABLE task_executions
    ADD COLUMN IF NOT EXISTS max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts BETWEEN 1 AND 20),
    ADD COLUMN IF NOT EXISTS timeout_seconds integer NOT NULL DEFAULT 300 CHECK (timeout_seconds BETWEEN 1 AND 86400),
    ADD COLUMN IF NOT EXISTS attempt integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS available_at timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS lease_until timestamptz,
    ADD COLUMN IF NOT EXISTS deadline timestamptz;

CREATE TABLE IF NOT EXISTS task_attempts (
    workflow_id uuid NOT NULL,
    task_key text NOT NULL,
    attempt integer NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    outcome text CHECK (outcome IN ('succeeded', 'failed', 'timed_out', 'lease_expired')),
    PRIMARY KEY (workflow_id, task_key, attempt),
    FOREIGN KEY (workflow_id, task_key) REFERENCES task_executions(workflow_id, task_key) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS task_executions_leases
    ON task_executions (lease_until, workflow_id, task_key) WHERE status = 'running';

-- Phase 2 had no durable ownership for running tasks.
UPDATE task_executions SET status = 'ready', redis_dispatch_after = '-infinity'
WHERE status = 'running' AND lease_until IS NULL;
