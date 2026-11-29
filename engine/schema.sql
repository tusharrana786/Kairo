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
UPDATE task_executions SET status = 'ready'
WHERE status = 'running' AND lease_until IS NULL;

CREATE TABLE IF NOT EXISTS task_outbox (
    workflow_id uuid NOT NULL,
    task_key text NOT NULL,
    task_type text NOT NULL,
    attempt integer NOT NULL CHECK (attempt > 0),
    publish_after timestamptz NOT NULL,
    PRIMARY KEY (workflow_id, task_key),
    FOREIGN KEY (workflow_id, task_key) REFERENCES task_executions(workflow_id, task_key) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS task_outbox_due
    ON task_outbox (publish_after, workflow_id, task_key);

CREATE OR REPLACE FUNCTION sync_task_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status = 'ready' THEN
        INSERT INTO task_outbox (workflow_id, task_key, task_type, attempt, publish_after)
        VALUES (NEW.workflow_id, NEW.task_key, NEW.task_type, NEW.attempt + 1, NEW.available_at)
        ON CONFLICT (workflow_id, task_key) DO UPDATE SET
            task_type = EXCLUDED.task_type,
            attempt = EXCLUDED.attempt,
            publish_after = EXCLUDED.publish_after;
    ELSIF TG_OP = 'UPDATE' THEN
        IF OLD.status = 'ready' THEN
            DELETE FROM task_outbox WHERE workflow_id = NEW.workflow_id AND task_key = NEW.task_key;
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS sync_task_outbox ON task_executions;
CREATE TRIGGER sync_task_outbox
    AFTER INSERT OR UPDATE OF status, available_at ON task_executions
    FOR EACH ROW EXECUTE FUNCTION sync_task_outbox();

INSERT INTO task_outbox (workflow_id, task_key, task_type, attempt, publish_after)
SELECT workflow_id, task_key, task_type, attempt + 1, available_at
FROM task_executions WHERE status = 'ready'
ON CONFLICT (workflow_id, task_key) DO NOTHING;

ALTER TABLE task_executions DROP COLUMN IF EXISTS redis_dispatch_after;

ALTER TABLE workflow_executions DROP CONSTRAINT IF EXISTS workflow_executions_status_check;
ALTER TABLE workflow_executions ADD CONSTRAINT workflow_executions_status_check
    CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'cancelled'));
ALTER TABLE task_executions DROP CONSTRAINT IF EXISTS task_executions_status_check;
ALTER TABLE task_executions ADD CONSTRAINT task_executions_status_check
    CHECK (status IN ('blocked', 'ready', 'running', 'succeeded', 'failed', 'cancelled'));
ALTER TABLE task_attempts DROP CONSTRAINT IF EXISTS task_attempts_outcome_check;
ALTER TABLE task_attempts ADD CONSTRAINT task_attempts_outcome_check
    CHECK (outcome IN ('succeeded', 'failed', 'timed_out', 'lease_expired', 'cancelled'));

ALTER TABLE task_executions ADD COLUMN IF NOT EXISTS retry_base integer NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS workflow_executions_history
    ON workflow_executions (created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS task_logs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    workflow_id uuid NOT NULL,
    task_key text NOT NULL,
    attempt integer NOT NULL,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    level text NOT NULL CHECK (level IN ('debug', 'info', 'warning', 'error')),
    message text NOT NULL,
    FOREIGN KEY (workflow_id, task_key, attempt)
        REFERENCES task_attempts (workflow_id, task_key, attempt) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS task_logs_by_attempt
    ON task_logs (workflow_id, task_key, attempt, id);
