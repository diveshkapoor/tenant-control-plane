-- Initial schema: tenants, tasks, the transactional outbox, and the inbound
-- idempotency ledger.
--
-- Invariants that matter are enforced by the database rather than only by
-- application code, so a bug in a handler produces a constraint violation
-- instead of silent corruption.

CREATE TABLE tenants (
    id          uuid        PRIMARY KEY,
    slug        text        NOT NULL,
    name        text        NOT NULL,
    status      text        NOT NULL,
    version     integer     NOT NULL,
    created_at  timestamptz NOT NULL,
    updated_at  timestamptz NOT NULL,

    -- Slugs are unique across every tenant that has ever existed. Destroying a
    -- tenant sets status = 'destroyed'; the row is never deleted, so this plain
    -- unique constraint (not a partial one) keeps the slug reserved forever.
    -- It is also what makes concurrent creates of the same slug resolve to
    -- exactly one winner: the loser's INSERT raises a unique violation.
    CONSTRAINT tenants_slug_key UNIQUE (slug),

    CONSTRAINT tenants_name_not_empty CHECK (length(btrim(name)) > 0),
    CONSTRAINT tenants_version_positive CHECK (version >= 1),
    CONSTRAINT tenants_slug_shape CHECK (slug ~ '^[a-z][-a-z0-9]{1,26}[a-z0-9]$'),
    CONSTRAINT tenants_status_valid CHECK (
        status IN ('provisioning', 'active', 'updating', 'destroying', 'destroyed', 'failed')
    )
);

-- Supports keyset pagination over the default ordering.
CREATE INDEX tenants_created_at_id_idx ON tenants (created_at DESC, id DESC);
CREATE INDEX tenants_status_idx ON tenants (status);


CREATE TABLE tasks (
    id            uuid        PRIMARY KEY,
    tenant_id     uuid        NOT NULL REFERENCES tenants (id) ON DELETE RESTRICT,
    type          text        NOT NULL,
    status        text        NOT NULL,
    error_code    text,
    error_message text,
    created_at    timestamptz NOT NULL,
    updated_at    timestamptz NOT NULL,

    CONSTRAINT tasks_type_valid CHECK (type IN ('deploy', 'update', 'destroy')),
    CONSTRAINT tasks_status_valid CHECK (
        status IN ('accepted', 'in_progress', 'done', 'failed')
    )
);

CREATE INDEX tasks_created_at_id_idx ON tasks (created_at DESC, id DESC);
CREATE INDEX tasks_tenant_created_idx ON tasks (tenant_id, created_at DESC, id DESC);
CREATE INDEX tasks_status_idx ON tasks (status);

-- "At most one open task per tenant" is produced by the tenant status guards in
-- the application: a mutation is only allowed from a settled status, and
-- performing it parks the tenant in an in-flight status until the task
-- finishes. This index does not implement that rule -- it asserts it. If a
-- future change ever lets two open tasks through, the second INSERT fails
-- loudly here instead of quietly corrupting a tenant's lifecycle.
CREATE UNIQUE INDEX tasks_one_open_per_tenant_idx
    ON tasks (tenant_id)
    WHERE status IN ('accepted', 'in_progress');


-- Transactional outbox.
--
-- A row is written in the *same transaction* as the tenant and task it belongs
-- to. A background relay publishes rows that have not been published yet and
-- stamps published_at. That is what makes "never publish before the commit, and
-- never on a rollback" structurally true rather than a thing we remembered to
-- do: on rollback the outbox row disappears with everything else.
CREATE TABLE outbox (
    id           bigserial   PRIMARY KEY,
    event_id     uuid        NOT NULL,
    exchange     text        NOT NULL,
    routing_key  text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    attempts     integer     NOT NULL DEFAULT 0,
    last_error   text
);

-- The relay only ever asks for unpublished rows, so the index covers only those.
-- Once a row is published it drops out of the index and stops costing anything.
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;


-- Inbound idempotency ledger.
--
-- The primary key is the worker's update_id, which is derived deterministically
-- from (task_id, status). Inserting it in the same transaction as the task and
-- tenant writes means "has this update already been applied?" and "apply this
-- update" commit or roll back together -- a redelivery can never apply twice.
CREATE TABLE processed_task_updates (
    update_id    uuid        PRIMARY KEY,
    task_id      uuid        NOT NULL,
    status       text        NOT NULL,
    decision     text        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT processed_decision_valid CHECK (decision IN ('apply', 'ignore'))
);

CREATE INDEX processed_task_updates_task_idx ON processed_task_updates (task_id);
