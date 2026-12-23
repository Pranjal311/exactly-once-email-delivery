# Exactly-once campaign delivery

The sending core of a multi-tenant email CRM. It creates campaigns, expands their audience, sends one email per recipient through an external provider, and ingests delivery webhooks. Every step stays correct while clients retry, processes are `kill -9`'d, internal messages are duplicated, and the provider times out after accepting.

- **Design and the reasoning behind it:** [DESIGN.md](DESIGN.md)
- **Chaos test results and throughput:** [RESULTS.md](RESULTS.md)
- **How AI was used:** [AI_USAGE.md](AI_USAGE.md)

## Run it

Requirements: Docker (with Compose v2). Go 1.26+ is needed only to run the tests and the chaos test.

```bash
docker compose up --build        # or: make up
```

That one command starts:

| Container | What it is |
|---|---|
| `app-db` | Postgres 16, the system of record (Cloud SQL locally) |
| `provider-db` | Postgres for the mock provider only, a separate database |
| `pubsub` | Google Pub/Sub emulator |
| `migrate`, `seed` | One-shot jobs: schema, then seed data (about 25s for 1M contacts) |
| `api-1`, `api-2` | REST API and webhook endpoint |
| `worker-1`, `worker-2` | Expansion and sending |
| `dispatcher-1`, `dispatcher-2` | Outbox relay, reaper, cancel finaliser, completion |
| `provider-1`, `provider-2` | Mock email provider |
| `lb` | nginx in front of the API (`:8080`) and the provider (`:8090`) |

Try it:

```bash
# tenant-c has 50 contacts (5 suppressed)
curl -s -XPOST localhost:8080/campaigns -H 'Idempotency-Key: demo-1' \
  -d '{"tenantId":"tenant-c","contactListId":"all","subject":"Hi","body":"Hello"}'
curl -s "localhost:8080/campaigns/<id>?tenantId=tenant-c"
```

Tests and chaos:

```bash
make test         # failure-scenario tests against a real Postgres (testcontainers)
make test-race    # same, with the race detector
make chaos        # 100k recipients under chaos; writes results/chaos.md
```

## API

Every request names a tenant, through the `X-Tenant-ID` header, the `tenantId` query parameter or the `tenantId` body field. If more than one is given, they must agree. A request for another tenant's ids returns `404`, exactly as if the id did not exist.

| Endpoint | Behaviour |
|---|---|
| `POST /campaigns` | Body `{tenantId, contactListId, subject, body}`. Returns `201` with the campaign. With `Idempotency-Key`: the same key and body return `200` with the original campaign and header `Idempotent-Replayed: true`; the same key with a different body returns `422`. Keys are scoped per tenant. An unknown list returns `404`. |
| `GET /campaigns/:id` | The campaign, its `status` (`active` \| `cancelling` \| `cancelled` \| `completed`) and `counts` for `queued`, `sending`, `sent`, `delivered`, `bounced`, `complained`, `failed`, `suppressed` and `cancelled`, plus `total`. |
| `POST /campaigns/:id/cancel` | `200` means no new email for this campaign will reach the provider. Repeating it is idempotent. Returns `409` if the campaign is already completed, and `503` with `Retry-After` if in-flight sends haven't drained within 45s (retry it). |
| `POST /contacts/:id/unsubscribe` | Suppresses the contact for every future send of that tenant. Idempotent. |
| `POST /webhooks/provider` | Provider events, HMAC-signed (`X-Provider-Timestamp`, `X-Provider-Signature`). Returns `401` for a bad signature and `2xx` only after the event is committed. |

Errors look like `{"error": "..."}`.

### Mock provider (`:8090`)

| Endpoint | Behaviour |
|---|---|
| `POST /send` | Body `{to, subject, body, metadata}`. Honours `Idempotency-Key` for `DEDUPE_WINDOW` (default 10m). Returns `{message_id, replayed}`. |
| `GET /messages?ref=` | Lookup of sent messages by our recipient reference. It plays the role of a provider activity API, such as SendGrid's Email Activity API. |
| `POST /admin/faults` | `{error_rate, timeout_rate, latency_ms}`, shared by both instances. |
| `GET /admin/sent-log?campaign_id=` | Ground-truth log of every email actually sent (NDJSON). |
| `GET /admin/webhooks?campaign_id=` | Every signed webhook, for replay. |

Webhooks arrive 1–60s after a send. 10% are sent twice and 10% arrive out of order. Some bounces are followed by a stale `delivered` (worked example B), and complaints follow a `delivered`. Any non-2xx response is retried with backoff.

## Assumptions

1. **Authentication happens upstream.** An API gateway authenticates the caller and sets the tenant; this service trusts `tenantId`. Isolation is still enforced in the database (row-level security plus composite foreign keys), so a bug in a query cannot leak data across tenants.
2. **The provider contract:**
   - A `5xx` means nothing was sent.
   - A timeout or a dropped connection means "unknown".
   - The provider echoes `metadata` on its webhooks, and offers a lookup of sent messages by that metadata. Real providers have both (SendGrid `custom_args` and the Activity API, Mailgun user-variables and the Events API).
3. **One email per recipient.** One recipient is one `(campaign, contact)` pair, even if a contact somehow appears twice in a list.
4. **Suppression timing:**
   - Contacts suppressed when a campaign starts become `suppressed` at expansion.
   - Contacts who unsubscribe later become `suppressed` when a worker reaches them.
   - An email that a worker had already handed to the provider (in flight, at most one lease, 30s) can still arrive. "Future sends" is read as sends not yet started.
5. **Final states:**
   - `complained` is reported separately from `delivered` and outranks it.
   - `sending` (handed to a worker but not yet confirmed) is reported separately from `queued`.
6. **Cancel waits for in-flight sends.** If a campaign is cancelled while it is still being expanded, the remaining contacts still get recipient rows, marked `cancelled`, so the counts add up to the list size. Cancel waits for in-flight sends to finish (bounded by the 30s lease) before returning `200`.
7. **Completion.** A campaign is `completed` when no recipient is queued or in flight. Webhooks keep updating counts afterwards.
8. **Bounces suppress permanently.** Every bounce is treated as a hard bounce and suppresses the contact, because the mock provider has no soft bounces.

## Failure scenarios handled

Each is covered by a test in [tests/scenarios_test.go](tests/scenarios_test.go) or [mockprovider/provider_test.go](mockprovider/provider_test.go), and by the chaos run. [DESIGN.md](DESIGN.md) §5 maps each scenario to the code that handles it, with file and line.

| Scenario | Test |
|---|---|
| Client retries `POST /campaigns`, including 50 concurrent duplicates | `TestCreateIdempotency`, `TestCreateConcurrentDuplicates` |
| Pub/Sub delivers the same work twice, concurrently, to several instances | `TestConcurrentDuplicateChunkDelivery` |
| A worker crashes after the provider accepted, before recording (worked example C) | `TestWorkedExample` |
| A worker stalls past its lease and resumes (zombie) | `TestZombieWorkerIsFenced` |
| The worker's VM is suspended mid-send, so its own clock stops while the lease expires | `TestSuspendedWorkerChecksDatabaseClock` |
| The provider times out after accepting | `TestTimeoutAfterAcceptRetriesSafely` |
| A recipient is reclaimed after the 10-minute dedupe window (the uncertain window) | `TestUncertainWindow` |
| The provider keeps returning `500` | `TestProviderErrorsEventuallyFail` |
| Cancel races with in-flight sends | `TestCancelStopsSends` |
| A contact unsubscribes before their email is sent | `TestWorkedExample` |
| Webhooks are duplicated, out of order or conflicting (bounce then delivered, complaint before delivered) | `TestWebhookRules` |
| A webhook arrives before the worker has recorded the send | `TestWebhookBeforeSendRecorded` |
| A webhook has a bad signature | `TestWebhookRules` |
| A webhook names an unknown recipient | `TestWebhookRules` |
| The expander crashes mid-list and two copies resume concurrently | `TestExpanderResumesExactly` |
| The outbox relay crashes after publishing, before committing | `TestOutboxRedeliveryIsHarmless` |
| A request names another tenant's ids, or a query forgets the tenant filter | `TestTenantIsolation` |
| Application code attempts an illegal state transition | `TestStateMachineEnforcedByDatabase` |
| The provider's dedupe window is honoured, then expires | `TestProviderDedupeWindow` |
| A message is lost in Pub/Sub (emulator killed, ack lost) | Chaos run: the dispatcher re-kicks from Postgres |
| An API instance crashes mid-cancel | Dispatcher `finishStaleCancels` |

## Known gaps and deferred work

- **Time box.** This went past the suggested 6–8 hours. The core (schema, API, sender, webhooks, cancel, tests) came first; the extra time went into verification: the 100k chaos runs, the 1M-recipient run (which found and led to fixing a real duplicate-send bug, see RESULTS.md) and the docs.

- **No per-tenant fairness or rate limiting.** One huge campaign can take most of the send capacity; DESIGN.md §9 describes the fix. There is also no per-provider rate limiting or backpressure beyond the worker concurrency settings.
- **No soft bounces, retries of bounced mail, or scheduled campaigns.**
- **Webhook timestamps aren't checked for age.** Replay is harmless because events are deduplicated by event id, but a production system would also reject stale signatures.
- **Old rows aren't cleaned up.** `provider_events`, `campaign_counters` shards and recipients of old campaigns are never archived or partitioned (DESIGN.md §9).
- **Two inherent gaps in the unsubscribe and cancel guarantees.** An email that was in flight when the contact unsubscribed can still arrive. Cancel's guarantee relies on each worker confirming its lease on the database clock immediately before every provider call (DESIGN.md §4); a pause of more than one lease landing in the microseconds between that check and the request is not fenced.
- **Deployment is untested.** Terraform and `deploy/deploy.sh` were validated (`terraform validate`) but never applied to a real project. Cloud SQL is on a private IP via VPC peering, and Cloud Run reaches it through Direct VPC egress. The external HTTPS load balancer and Cloud Armor in front of the API are not included.
- **The mock provider holds its database transaction while delivering webhooks.** That is simple and correct, but it limits webhook throughput.
