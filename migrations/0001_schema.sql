-- 0001_schema.sql
-- Core schema. Correctness rules live here (constraints, FKs, triggers),
-- not only in application code. See DESIGN.md "Data model".

-- ---------------------------------------------------------------------------
-- Tenants and audience
-- ---------------------------------------------------------------------------
CREATE TABLE tenants (
    id         text PRIMARY KEY,
    name       text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE contacts (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id  text NOT NULL REFERENCES tenants(id),
    email      text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    -- Target for composite FKs: lets child rows prove the contact belongs to
    -- *their* tenant. A recipient can never point at another tenant's contact.
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, email)
);

CREATE TABLE contact_lists (
    tenant_id  text NOT NULL REFERENCES tenants(id),
    id         text NOT NULL,
    name       text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id)
);

CREATE TABLE contact_list_members (
    tenant_id  text   NOT NULL,
    list_id    text   NOT NULL,
    contact_id bigint NOT NULL,
    -- PK order (tenant, list, contact) is exactly the keyset-pagination order
    -- the expander uses, so expansion is an index range scan.
    PRIMARY KEY (tenant_id, list_id, contact_id),
    FOREIGN KEY (tenant_id, list_id)    REFERENCES contact_lists (tenant_id, id),
    FOREIGN KEY (tenant_id, contact_id) REFERENCES contacts (tenant_id, id)
);

-- One row per suppressed contact. PK makes unsubscribe naturally idempotent.
CREATE TABLE suppressions (
    tenant_id  text   NOT NULL,
    contact_id bigint NOT NULL,
    reason     text   NOT NULL CHECK (reason IN ('unsubscribed', 'bounced', 'complained', 'imported')),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, contact_id),
    FOREIGN KEY (tenant_id, contact_id) REFERENCES contacts (tenant_id, id)
);

-- ---------------------------------------------------------------------------
-- Campaigns
-- ---------------------------------------------------------------------------
CREATE TABLE campaigns (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id      text NOT NULL REFERENCES tenants(id),
    list_id        text NOT NULL,
    subject        text NOT NULL,
    body           text NOT NULL,
    -- active     : expanding and/or sending
    -- cancelling : cancel accepted, waiting for in-flight leases to drain
    -- cancelled  : no new email will be sent
    -- completed  : every recipient reached a non-queued state
    status         text NOT NULL DEFAULT 'active'
                   CHECK (status IN ('active', 'cancelling', 'cancelled', 'completed')),
    expand_cursor  bigint NOT NULL DEFAULT 0,   -- last contact_id expanded (keyset cursor)
    expand_chunks  int    NOT NULL DEFAULT 0,   -- number of chunks created so far
    expanded_at    timestamptz,                 -- set once the whole list is expanded
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    cancelled_at   timestamptz,
    completed_at   timestamptz,
    UNIQUE (tenant_id, id),
    FOREIGN KEY (tenant_id, list_id) REFERENCES contact_lists (tenant_id, id),
    CHECK ((status = 'cancelled') = (cancelled_at IS NOT NULL)),
    CHECK ((status = 'completed') = (completed_at IS NOT NULL))
);
CREATE INDEX campaigns_live_idx ON campaigns (status, updated_at) WHERE status IN ('active', 'cancelling', 'cancelled');

-- Client Idempotency-Key for POST /campaigns. Inserted in the same
-- transaction as the campaign: either both exist or neither does.
CREATE TABLE idempotency_keys (
    tenant_id    text NOT NULL,
    key          text NOT NULL,
    request_hash text NOT NULL,
    campaign_id  uuid NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, key),          -- keys are scoped per tenant
    FOREIGN KEY (tenant_id, campaign_id) REFERENCES campaigns (tenant_id, id)
);

-- A chunk is the unit of internal work (~1000 recipients). The reaper uses
-- this small table instead of scanning millions of recipient rows.
CREATE TABLE campaign_chunks (
    campaign_id uuid NOT NULL REFERENCES campaigns(id),
    chunk_no    int  NOT NULL,
    kicked_at   timestamptz NOT NULL DEFAULT now(),  -- last time work was published for it
    done_at     timestamptz,
    PRIMARY KEY (campaign_id, chunk_no)
);
CREATE INDEX campaign_chunks_pending_idx ON campaign_chunks (kicked_at) WHERE done_at IS NULL;

-- ---------------------------------------------------------------------------
-- Recipients: one row = exactly one email that must be sent.
-- ---------------------------------------------------------------------------
CREATE TABLE recipients (
    id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id           text   NOT NULL,
    campaign_id         uuid   NOT NULL,
    contact_id          bigint NOT NULL,
    chunk_no            int    NOT NULL,
    state               text   NOT NULL CHECK (state IN (
                            'queued', 'sending', 'sent', 'delivered', 'bounced',
                            'complained', 'failed', 'suppressed', 'cancelled')),
    -- Fencing token: incremented on every claim. Every write by a worker is
    -- conditional on the token it claimed with, so a worker that lost its
    -- lease (paused, partitioned, slow) cannot overwrite the new owner.
    lease_token         bigint NOT NULL DEFAULT 0,
    lease_owner         text,
    lease_until         timestamptz,
    claims              int    NOT NULL DEFAULT 0,   -- how many times it was claimed
    -- Provider Idempotency-Key = 'r<id>-g<idem_generation>'. The generation
    -- only changes after reconciliation proved the old key was never sent.
    idem_generation     int    NOT NULL DEFAULT 0,
    first_attempt_at    timestamptz,  -- first send attempt under the current generation
    provider_message_id text,
    last_error          text,
    sent_at             timestamptz,
    updated_at          timestamptz NOT NULL DEFAULT now(),
    -- Exactly one recipient per (campaign, contact).
    UNIQUE (campaign_id, contact_id),
    FOREIGN KEY (tenant_id, campaign_id) REFERENCES campaigns (tenant_id, id),
    FOREIGN KEY (tenant_id, contact_id)  REFERENCES contacts (tenant_id, id),
    CHECK (state <> 'sending' OR (lease_owner IS NOT NULL AND lease_until IS NOT NULL)),
    CHECK (state NOT IN ('sent', 'delivered', 'bounced', 'complained') OR provider_message_id IS NOT NULL)
);
-- Claim path: rows of one chunk that still need work.
CREATE INDEX recipients_work_idx ON recipients (campaign_id, chunk_no, id) WHERE state IN ('queued', 'sending');
-- Cancel drain and reaper: live/expired leases.
CREATE INDEX recipients_lease_idx ON recipients (campaign_id, lease_until) WHERE state = 'sending';

-- Rank used by webhook handling: a transition is only allowed upwards.
-- suppressed/cancelled are -1: never sent, never touched by webhooks.
CREATE FUNCTION recipient_state_rank(s text) RETURNS int
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE s
        WHEN 'queued'     THEN 0
        WHEN 'sending'    THEN 1
        WHEN 'failed'     THEN 2
        WHEN 'sent'       THEN 3
        WHEN 'delivered'  THEN 4
        WHEN 'bounced'    THEN 5
        WHEN 'complained' THEN 6
        ELSE -1
    END
$$;

-- Terminal states may never go back to a non-terminal one. This is a
-- database-level backstop for every code path (workers, webhooks, cancel).
CREATE FUNCTION recipients_guard_transition() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.state = NEW.state THEN
        RETURN NEW;
    END IF;
    IF OLD.state IN ('suppressed', 'cancelled') THEN
        RAISE EXCEPTION 'illegal recipient transition % -> % (id=%)', OLD.state, NEW.state, OLD.id
            USING ERRCODE = 'check_violation';
    END IF;
    IF OLD.state IN ('sent', 'delivered', 'bounced', 'complained')
       AND recipient_state_rank(NEW.state) <= recipient_state_rank(OLD.state) THEN
        RAISE EXCEPTION 'illegal recipient transition % -> % (id=%)', OLD.state, NEW.state, OLD.id
            USING ERRCODE = 'check_violation';
    END IF;
    IF OLD.state = 'failed' AND NEW.state NOT IN ('sent', 'delivered', 'bounced', 'complained') THEN
        RAISE EXCEPTION 'illegal recipient transition % -> % (id=%)', OLD.state, NEW.state, OLD.id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER recipients_guard_transition
    BEFORE UPDATE OF state ON recipients
    FOR EACH ROW EXECUTE FUNCTION recipients_guard_transition();

-- ---------------------------------------------------------------------------
-- Exact counts at high update rates: sharded counters maintained by
-- statement-level triggers with transition tables. Every state change and its
-- counter delta commit in the same transaction, so counts are exact; the
-- random shard spreads concurrent writers over 16 rows instead of one hot row.
-- ---------------------------------------------------------------------------
CREATE TABLE campaign_counters (
    campaign_id uuid     NOT NULL,
    state       text     NOT NULL,
    shard       smallint NOT NULL,
    n           bigint   NOT NULL DEFAULT 0,
    PRIMARY KEY (campaign_id, state, shard)
);

CREATE FUNCTION recipients_count_insert() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE s smallint := floor(random() * 16)::smallint;
BEGIN
    INSERT INTO campaign_counters (campaign_id, state, shard, n)
    SELECT campaign_id, state, s, count(*)
    FROM new_rows GROUP BY campaign_id, state
    ORDER BY campaign_id, state          -- fixed lock order: no deadlocks between writers
    ON CONFLICT (campaign_id, state, shard) DO UPDATE SET n = campaign_counters.n + EXCLUDED.n;
    RETURN NULL;
END $$;

CREATE FUNCTION recipients_count_update() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE s smallint := floor(random() * 16)::smallint;
BEGIN
    INSERT INTO campaign_counters (campaign_id, state, shard, n)
    SELECT campaign_id, state, s, sum(d)
    FROM (
        SELECT campaign_id, state, 1 AS d FROM new_rows
        UNION ALL
        SELECT campaign_id, state, -1 AS d FROM old_rows
    ) x
    GROUP BY campaign_id, state
    HAVING sum(d) <> 0
    ORDER BY campaign_id, state
    ON CONFLICT (campaign_id, state, shard) DO UPDATE SET n = campaign_counters.n + EXCLUDED.n;
    RETURN NULL;
END $$;

CREATE TRIGGER recipients_count_insert
    AFTER INSERT ON recipients REFERENCING NEW TABLE AS new_rows
    FOR EACH STATEMENT EXECUTE FUNCTION recipients_count_insert();

CREATE TRIGGER recipients_count_update
    AFTER UPDATE ON recipients REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
    FOR EACH STATEMENT EXECUTE FUNCTION recipients_count_update();

-- ---------------------------------------------------------------------------
-- Transactional outbox: follow-up work is written in the same transaction
-- as the state change that requires it, then relayed to Pub/Sub.
-- ---------------------------------------------------------------------------
CREATE TABLE outbox (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic        text  NOT NULL,
    payload      jsonb NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

-- ---------------------------------------------------------------------------
-- Webhook inbox: event_id PK makes duplicate deliveries a no-op.
-- ---------------------------------------------------------------------------
CREATE TABLE provider_events (
    event_id            text PRIMARY KEY,
    provider_message_id text NOT NULL,
    recipient_id        bigint,
    event_type          text NOT NULL CHECK (event_type IN ('delivered', 'bounced', 'complained')),
    occurred_at         timestamptz NOT NULL,
    received_at         timestamptz NOT NULL DEFAULT now(),
    outcome             text NOT NULL   -- applied | ignored_lower_rank | unknown_recipient | ...
);
CREATE INDEX provider_events_recipient_idx ON provider_events (recipient_id);
