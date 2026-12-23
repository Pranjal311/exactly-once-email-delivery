# DESIGN

**Core idea: Postgres is the only source of truth.** Every state change is a conditional, monotonic `UPDATE` that constraints and triggers check. Queues only *wake up* work and never own it, so a lost, duplicated, reordered or concurrent message cannot change any outcome. The provider's Idempotency-Key is derived from the **recipient**, not from the attempt, so two workers sending the same recipient inside the provider's dedupe window still produce one email.

## 1. Architecture

```
client ──HTTPS──► LB ─► api ×2 ──────────────┐  writes campaign + outbox in 1 tx
                                              ▼
provider ──webhooks──► LB ─► api ×2 ──► Postgres (Cloud SQL) ◄──── dispatcher ×2
   ▲                                    ▲  ▲            │ outbox relay, reaper,
   │ POST /send, GET /messages          │  │            │ cancel finaliser, completion
   └────────────── worker ×2 ───────────┘  │            ▼
                    ▲  claim/lease/fence   │      Pub/Sub topics: campaign-expand,
                    └──────── pull ────────┴────  campaign-send  (wake-ups only)
```

| Component | GCP service | Why |
|---|---|---|
| api, worker, dispatcher | **Cloud Run** (min 2 instances; CPU always on for worker and dispatcher) | Stateless containers that scale horizontally; no cluster to operate. |
| Database | **Cloud SQL for PostgreSQL 16**, regional HA | Correctness depends on transactions, row locks, `SKIP LOCKED`, foreign keys, triggers and row-level security. A synchronous standby means a committed write survives a zone failure. |
| Work queue | **Pub/Sub** | Managed and at-least-once, with competing consumers and automatic ack extension. Ordering and exactly-once are deliberately not relied on. |
| Secrets | **Secret Manager** | DSNs and the webhook HMAC secret. |
| Load balancer | Cloud Run's built-in LB plus an HTTPS LB (nginx locally) | |

Locally: Postgres containers, the Pub/Sub emulator, nginx, and two of every component (`docker-compose.yml`). Terraform is in `deploy/terraform/main.tf`.

## 2. Data model ([migrations/0001_schema.sql](migrations/0001_schema.sql))

| Table | Keys, constraints, indexes | Why |
|---|---|---|
| `contacts` | `UNIQUE(tenant_id,id)`, `UNIQUE(tenant_id,email)` | The `(tenant_id,id)` key is the target of composite FKs, so every child row *proves* it belongs to the same tenant. |
| `contact_list_members` | PK `(tenant_id,list_id,contact_id)` | The PK order is the expander's keyset-pagination order, so expansion is an index range scan. |
| `suppressions` | PK `(tenant_id,contact_id)` | One suppression per contact per tenant, so unsubscribe is idempotent. |
| `campaigns` | `CHECK status IN (...)`; `CHECK` that `cancelled_at` / `completed_at` match the status | Expansion cursor (`expand_cursor`, `expand_chunks`) lives on the row, so expansion is resumable. |
| `idempotency_keys` | PK `(tenant_id,key)`; FK to campaign | Inserted in the campaign's transaction. Concurrent duplicates serialise on the PK. |
| `recipients` | **`UNIQUE(campaign_id,contact_id)`**; composite FKs to campaign and contact; `CHECK` that `sending` has a lease; `CHECK` that sent states have a provider id | The unique key means one email per pair. |
| ↳ indexes | partial `(campaign_id,chunk_no,id) WHERE state IN ('queued','sending')`; partial `(campaign_id,lease_until) WHERE state='sending'` | Both stay small: only unfinished rows are indexed. |
| ↳ triggers | `recipients_guard_transition` ([:163](migrations/0001_schema.sql#L163)) | Rejects illegal transitions from *any* code path (bounced→delivered, suppressed→sending, …). |
| `campaign_counters` | PK `(campaign_id,state,shard)`, 16 shards | Exact counts, see §7. |
| `campaign_chunks` | PK `(campaign_id,chunk_no)`; partial index on pending chunks | ~1,000 recipients per chunk. The reaper scans this small table instead of millions of recipients. |
| `outbox` | partial index `WHERE published_at IS NULL` | Transactional outbox, see §5. |
| `provider_events` | PK `event_id` | Webhook dedupe. |

**Tenant isolation, three layers:**
1. Every query filters by `tenant_id` and returns 404 on a mismatch.
2. Composite foreign keys make cross-tenant rows impossible to store.
3. Tenant-facing requests run as role `app_api` under **row-level security** keyed on `SET LOCAL app.tenant_id` ([0002_tenant_isolation.sql](migrations/0002_tenant_isolation.sql)). It **fails closed**: with no tenant set, no rows are visible. Background components are cross-tenant by nature and use `app_system`, which reaches rows through explicit permissive policies rather than `BYPASSRLS` ([0004_system_role_policies.sql](migrations/0004_system_role_policies.sql)), because Cloud SQL has no superuser to grant `BYPASSRLS`.

## 3. Database and isolation level

**READ COMMITTED**, plus explicit concurrency control at every contention point:

| Problem | Prevented by |
|---|---|
| Lost update and double processing | Every transition is an atomic compare-and-set: `UPDATE … WHERE state='sending' AND lease_token=$tok`. |
| Two workers claiming the same row | `FOR UPDATE SKIP LOCKED` plus a state predicate in one statement ([send.go:183](internal/send/send.go#L183)). |
| Write skew between cancel and claim | The claim takes `FOR KEY SHARE` on the campaign row ([send.go:171](internal/send/send.go#L171)); cancel takes `FOR UPDATE` ([campaign.go:262](internal/campaign/campaign.go#L262)). Those two lock modes conflict, so one of them always sees the other's commit. |
| Duplicate inserts under a race | Unique constraints with `ON CONFLICT`: idempotency keys, recipients, events, suppressions. |
| Two expanders on one campaign | `pg_advisory_xact_lock(campaign)` ([expand.go:55](internal/expand/expand.go#L55)). |

SERIALIZABLE would also be correct, but at 1,000+ writes/s it would turn hot-path contention into serialization-failure retries. The explicit locks above are cheaper and easier to reason about.

## 4. Work ownership: leases, fencing tokens and time fences

- **Claim** ([send.go:159](internal/send/send.go#L159)): in one transaction, take up to 100 rows of a chunk that are `queued`, or `sending` with an expired lease, using `SKIP LOCKED`. The same statement sets `state='sending'`, `lease_owner`, `lease_until = now() + 30s`, **`lease_token = lease_token + 1`** and `first_attempt_at` (if not already set).
- **Fencing in the database:** every later write by the worker is conditional on `lease_token = <mine> AND state = 'sending'`:
  - `finish` at [send.go:401](internal/send/send.go#L401)
  - `release` at [send.go:420](internal/send/send.go#L420)
  - `bumpGeneration` at [send.go:457](internal/send/send.go#L457)

  **A worker that resumes late** (GC pause, SIGSTOP, partition) gets 0 rows updated, logs it and drops its result. The newer owner's state stands (`TestZombieWorkerIsFenced`).
- **Fencing the provider by time.** The provider doesn't know our tokens, so a zombie could still *call* it. Two rules handle this:
  1. A worker starts no provider call later than `claimStart + lease − 5s`, measured on its own monotonic clock from a point taken *before* the claim ([send.go:305](internal/send/send.go#L305)). Each request's timeout is capped to that deadline.
  2. **Right before every call**, the worker confirms on the **database clock** that it still holds the token and has more than 5s of lease left ([send.go:312](internal/send/send.go#L312), `leaseValid` at [send.go:431](internal/send/send.go#L431)). Rule 1 alone is not enough: a suspended VM stops the guest's monotonic clock, so a worker woken after 50 minutes still believes its lease is fresh. The first 1M run found exactly this (RESULTS.md); `TestSuspendedWorkerChecksDatabaseClock` reproduces it. The cost is one primary-key read per call (clean throughput fell from 5,148/s to 3,439/s).
  3. Even when a zombie does send, the Idempotency-Key is `r<recipient>-g<generation>`, so the zombie and the new owner make **one** email inside the dedupe window. What remains is a pause of more than 9 minutes landing exactly between the database check and the HTTP request, which can produce at most one duplicate; no fence can close it, because the provider cannot check our tokens.

## 5. State changes and follow-up work: transactional outbox

A state change that triggers work writes an `outbox` row **in the same transaction**:
- a new campaign triggers `expand` ([campaign.go:147](internal/campaign/campaign.go#L147));
- an expanded chunk triggers `send` ([expand.go:132](internal/expand/expand.go#L132));
- the reaper re-kicks stalled chunks the same way.

The relay ([outbox.go:74](internal/outbox/outbox.go#L74)) claims rows with `SKIP LOCKED`, publishes them, then marks them published. A crash between publish and mark means a second publish, which every consumer tolerates (`TestOutboxRedeliveryIsHarmless`). **Recovery doesn't depend on Pub/Sub keeping anything:** the dispatcher re-derives missing work from Postgres:
- chunks with pending rows and no recent kick ([dispatcher.go:76](internal/dispatcher/dispatcher.go#L76));
- stalled expansions ([:120](internal/dispatcher/dispatcher.go#L120)).

This is why the chaos test can `kill -9` the Pub/Sub emulator itself.

### Failure scenarios and where they are handled

| Failure | Mechanism |
|---|---|
| Client retries create, including concurrent duplicates | PK `(tenant_id,key)` with `ON CONFLICT DO NOTHING`; the loser re-reads the winner's campaign; a hash mismatch returns 422 ([campaign.go:88-163](internal/campaign/campaign.go#L88)). |
| Process killed mid-transaction | Postgres atomicity: the state change, counters and outbox row commit together or not at all. |
| Worker killed after the provider accepted | The row stays `sending`; the lease expires; it is reclaimed and re-sent with the *same* key, which the provider dedupes ([send.go:296](internal/send/send.go#L296), `TestWorkedExample` row C). |
| Duplicate or concurrent Pub/Sub delivery | `SKIP LOCKED` plus the state predicate in the claim; the expander's advisory lock and cursor ([expand.go:55-123](internal/expand/expand.go#L55)). |
| Provider timeout after accept | Treated as *uncertain* (`IsUncertain`) and retried with the same key ([send.go:333](internal/send/send.go#L333)). |
| Provider 5xx | Back off, then release with a lease backoff; `failed` only after `MaxClaims`, and only if no attempt was uncertain ([send.go:347-354](internal/send/send.go#L347)). |
| Lost Pub/Sub message, or emulator restart | The dispatcher re-kicks from `campaign_chunks` and `campaigns`; the subscriber recreates topics ([queue.go:157](internal/queue/queue.go#L157)). |
| Zombie worker | Fencing token plus time fence (§4). |
| Cancel racing with sends | §6. |
| API crashed mid-cancel | `finishStaleCancels` ([dispatcher.go:173](internal/dispatcher/dispatcher.go#L173)). |
| Webhook duplicate, out of order or early | §8. |
| Concurrent migrations from several instances | Session advisory lock ([db.go:120](internal/db/db.go#L120)). |
| A load-balanced instance dies | nginx retries refused connections on the other instance (`proxy_next_upstream error`, safe because every endpoint is idempotent). |

## 6. Cancel: "after 200, no new email"

([campaign.go:256](internal/campaign/campaign.go#L256))

1. Lock the campaign row `FOR UPDATE` and set `cancelling`. In-flight claim transactions (which hold `FOR KEY SHARE`) finish first. After this commit, every new claim sees `status != 'active'` and claims nothing.
2. Wait until no row of the campaign is `sending` with `lease_until > now()`. By the time-fence rule, no worker can *start* a provider call after its lease ends.
3. Set `cancelled` and return 200.

The dispatcher then moves `queued` rows to `cancelled` in batches of 5,000. For rows still `sending` with an expired lease, it **asks the provider** (lookup by ref) and records `sent` or `cancelled`. It never sends them ([dispatcher.go:219](internal/dispatcher/dispatcher.go#L219)).

## 7. The uncertain window (the hard question)

**What happens:** a send times out, the worker crashes, and the recipient is reclaimed 20 minutes later, when the provider would accept the same key as a *new* email. The claim returns `outsideWindow = first_attempt_at < now() − 9 min` (a 1-minute safety margin under the provider's 10). Then ([send.go:266](internal/send/send.go#L266)):

1. **Reconcile.** Ask the provider which messages carry `metadata.ref = <recipient id>` (`GET /messages?ref=`, the equivalent of SendGrid's Activity API or Mailgun's Events API). Any webhook that already arrived would have moved the row out of `sending` anyway.
2. **If found:** adopt the provider's message id and mark the recipient `sent`. **No resend.**
3. **If not found:** the old key provably produced no email, so bump `idem_generation`, which gives the new key `r<id>-g1`, and send. The bump is fenced and committed *before* the call, so a crash right after it is handled by the in-window rule.
4. **If the lookup itself fails:** release the recipient and try again later. It never guesses.

The same reconciliation is used when a contact unsubscribed while their email was uncertain, and when the dispatcher finalises cancelled campaigns. `TestUncertainWindow` covers both branches with an expired provider key, where a blind resend *would* have duplicated.

**The guarantee we weaken:** exactly-once becomes **at-least-once in one narrow case**: the provider accepted the email, but its lookup API hasn't indexed it yet when we reconcile. That needs a provider-side lag of over 9 minutes, *and* a crash exactly inside the uncertain window, *and* a lost webhook.

**Why this trade-off fits an email CRM:**
- The alternative, at-most-once, *silently drops* an email the customer paid to send, and nobody notices.
- A rare duplicate marketing email is visible and annoying but harmless.

We prefer the loud failure to the silent one. The reverse choice is one line (mark `failed` instead of bumping the generation) for tenants where duplicates are worse, such as transactional mail.

## 8. Webhooks

- **Authenticity:** HMAC-SHA256 over `timestamp.body`, compared in constant time; 401 on failure ([webhook.go:58](internal/webhook/webhook.go#L58)).
- **Duplicates:** `INSERT provider_events … ON CONFLICT (event_id) DO NOTHING`. A duplicate changes nothing ([webhook.go:83](internal/webhook/webhook.go#L83)).
- **Allowed transitions: upward only, by rank.** `sending(1) < failed(2) < sent(3) < delivered(4) < bounced(5) < complained(6)`, applied with the row locked ([webhook.go:118](internal/webhook/webhook.go#L118)) and backstopped by the guard trigger. `suppressed` and `cancelled` are never sent, so they never change: an event for one is logged as an anomaly.
- **Which event wins:** the most severe, *not* the latest timestamp.
  - A late `delivered` after `bounced` is ignored (worked example B).
  - `complained` beats `delivered` whatever the arrival order.
  - A `delivered` for a `failed` row upgrades it, because the provider's evidence beats our inference.
- **Early events:** an event can arrive before the worker records `sent` (timeout-after-accept). It is mapped by `metadata.ref`, so it applies directly to the `sending` row, and the worker's later fenced write is a no-op (`TestWebhookBeforeSendRecorded`).
- **Side effects:** a bounce or complaint inserts a suppression in the same transaction. The handler returns 2xx only after commit; any error returns 5xx, so the provider retries.

## 9. Counts at 1,000 updates per second

`GET /campaigns/:id` sums `campaign_counters`: 16 shards × ~9 states, O(1) regardless of campaign size. Statement-level `AFTER INSERT` and `AFTER UPDATE` triggers with transition tables ([:203-239](migrations/0001_schema.sql#L203)) compute the per-state delta of each statement and upsert it into a **random shard**, in the **same transaction** as the state change:

- **Exact:** the delta commits or rolls back with the change, and no code path can forget it.
- **No hot row:** concurrent writers spread over 16 rows.
- **Deadlock-free:** upserts are ordered by `(campaign_id, state)`.
- **Batched:** a 100-row claim produces at most 2 counter upserts, not 100.

`AssertCountersExact` (tests) and the chaos verifier compare counters to a full `GROUP BY`.

## 10. What breaks first at 100× the load (100k emails/s), and what we'd change

1. **Write throughput on the single primary breaks first.** Every email costs about 3 row updates (claim, result, webhook) plus counter upserts and index writes: ~500k writes/s at 100×. Changes:
   - **Partition `recipients` by hash of `campaign_id`**, then shard campaigns across several Cloud SQL or **AlloyDB** primaries. Everything about a recipient lives within one campaign, so no cross-shard transactions are needed.
   - Batch result writes (`UPDATE … FROM (VALUES …)`) instead of one statement per recipient.
2. **Webhook ingest.** It doubles the write load and arrives in bursts. Put Pub/Sub between the webhook endpoint and the database (acknowledge as soon as it's durable in Pub/Sub, apply in batches); dedupe still happens on `event_id`.
3. **Fairness.** One tenant's 1M campaign can starve others. Add per-tenant token buckets at claim time, and weighted chunk scheduling.
4. **Unbounded growth.** Cleanup is needed:
   - Archive finished campaigns' recipients to BigQuery and drop time partitions.
   - TTL `provider_events` past the provider's retry horizon.
   - Collapse counter shards once a campaign completes.
5. **Provider rate limits.** Add per-provider and per-domain token buckets, and route over several providers or IP pools.

Pub/Sub and Cloud Run scale horizontally and would not be the first bottleneck.
