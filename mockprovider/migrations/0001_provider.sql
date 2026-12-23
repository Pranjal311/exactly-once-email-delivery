-- Mock email provider schema. This database belongs to the provider only;
-- the CRM never connects to it (it is an external system).

-- Fault settings shared by all provider instances (single row).
CREATE TABLE faults (
    id           int PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    error_rate   float8 NOT NULL DEFAULT 0 CHECK (error_rate BETWEEN 0 AND 1),
    timeout_rate float8 NOT NULL DEFAULT 0 CHECK (timeout_rate BETWEEN 0 AND 1),
    latency_ms   int    NOT NULL DEFAULT 0 CHECK (latency_ms >= 0),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- Idempotency-Key memory. A key is honoured for the dedupe window only;
-- after that the same key sends a second email (by design of the exercise).
CREATE TABLE idempotency (
    key        text PRIMARY KEY,
    message_id text NOT NULL,
    first_seen timestamptz NOT NULL
);

-- Ground truth: one row per email actually sent.
CREATE TABLE sent_log (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_id      text NOT NULL UNIQUE,
    idempotency_key text,
    ref             text,
    campaign_id     text,
    to_addr         text NOT NULL,
    subject         text NOT NULL,
    final_outcome   text NOT NULL CHECK (final_outcome IN ('delivered', 'bounced', 'complained')),
    sent_at         timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX sent_log_ref_idx ON sent_log (ref);
CREATE INDEX sent_log_campaign_idx ON sent_log (campaign_id);

-- Outgoing webhooks, scheduled at send time in the same transaction.
CREATE TABLE webhook_queue (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     text NOT NULL,
    message_id   text NOT NULL,
    body         bytea NOT NULL,
    ts           bigint NOT NULL,
    signature    text NOT NULL,
    due_at       timestamptz NOT NULL,
    attempts     int NOT NULL DEFAULT 0,
    last_status  int,
    delivered_at timestamptz,
    is_duplicate boolean NOT NULL DEFAULT false
);
CREATE INDEX webhook_queue_due_idx ON webhook_queue (due_at) WHERE delivered_at IS NULL;
CREATE INDEX webhook_queue_message_idx ON webhook_queue (message_id);
