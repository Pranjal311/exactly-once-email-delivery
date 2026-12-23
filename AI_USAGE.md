# AI usage

## How AI was used

The whole build was done with **Claude Code (Claude Opus 5.5)** in VS Code, driven in one long session.

My role:
- choosing the scope and the key decisions;
- answering the design questions the agent raised;
- reviewing every file and pushing back where the output was wrong.

The agent's role:
- reading the assignment PDF;
- proposing a plan;
- writing the code, tests and documents;
- running everything against Docker.

**How I worked with it:**
1. **Plan before code.** I had it read the PDF and produce a written plan (architecture, data model, failure flows, test list) before writing anything. It asked me the decisions that were mine to make, and I chose:
   - **Go**, the same language as my day job, so I can defend every line;
   - **reconcile-then-resend** for the uncertain window.
2. **Database before code.** The schema and the correctness argument (leases, fencing tokens, outbox, monotonic webhook ranks) came first. The code was written to that argument, and the tests were written to *break* it.
3. **Prove, don't describe.** Every scenario in the README has a test that injects the failure against a real Postgres, and the chaos run checks the provider's ground-truth log. When a test failed, we first asked whether the test or the code was wrong before changing either.

**Key prompts** (paraphrased):
- "Can you read this?", followed by "we have to implement it, as best as we can … we want a very scalable design with retry and failure cases covered; go through the documentation of the requirement."
- "Should we use MongoDB or Postgres?" The agent argued for Postgres from the assignment's own wording ("correctness enforced by the database", GCP-managed services). I agreed.
- "Keep working", "then do it" and "what's the status?" while it built and tested each part.

## Places where AI output was wrong, and how it was caught

1. **A zombie test that could not fail for the right reason.**
   - *What happened:* the first `TestZombieWorkerIsFenced` simulated a stalled worker with a provider call that respected the caller's deadline. The test failed: the row was still `sending` and the rescuer never got it.
   - *What was really going on:* the code was correct. The sender's time fence cut its own call at the lease deadline and released the row, so no zombie ever existed. The test modelled the wrong thing.
   - *How it was caught:* we read the failure instead of patching the code to make it pass.
   - *Fix:* the fake provider's `Block` mode now ignores the caller's deadline, which models a process stalled while holding a successful response (GC pause, SIGSTOP). Then the fencing token is what saves us. A careless fix ("make the sender keep the lease longer") would have weakened the system to satisfy a bad test.

2. **Suppressing a reclaimed in-flight recipient would have rewritten history.**
   - *What happened:* the first claim query marked *any* claimed row whose contact had unsubscribed as `suppressed`, including rows reclaimed from `sending` after a crash.
   - *Why that's wrong:* such a row may already have been emailed. Recording it as `suppressed` contradicts the provider's log, and the database guard trigger would then reject the next webhook for it.
   - *How it was caught:* walking through the "unsubscribe during the uncertain window" case while writing the chaos verifier's rule "suppressed ⇒ zero emails".
   - *Fix:* only `queued` rows become `suppressed` at claim time. A reclaimed `sending` row of an unsubscribed contact goes through provider reconciliation first.

3. **The lock choice would have serialised all sending behind expansion.**
   - *What happened:* the first draft had the expander lock the campaign row `FOR UPDATE` and the claim lock it `FOR SHARE`. Those conflict, so every claim would wait behind every expansion chunk for a 1M campaign.
   - *How it was caught:* reviewing Postgres's lock-conflict table against "throughput ≥ 1,000/s while still expanding".
   - *Fix:* the expander uses a per-campaign advisory lock; the claim uses `FOR KEY SHARE`, which does not conflict with the expander's non-key `UPDATE` but does conflict with cancel's `FOR UPDATE`. That last conflict is what the cancel guarantee depends on.

4. **A correct sender that would have missed the throughput target.**
   - *What happened:* the first sender claimed 100 recipients, sent them concurrently, then **waited for the whole batch** before claiming more. It was correct, and every check passed, but the first chaos run averaged only **203 emails/s**.
   - *Why:* with 5% timeout-after-accept, almost every batch contained a call that hung for the full 5s request timeout, stalling the other 99.
   - *How it was caught:* by measuring throughput from the provider's ground-truth log instead of assuming it.
   - *Fix:* pipeline the sends (a semaphore bounds in-flight calls; the next batch is claimed as soon as a slot frees) and lower the provider timeout to 2s. Clean throughput went to about 5,100 emails/s. The fix didn't touch correctness: every write is still fenced by its own lease token.

5. **A fence that trusted the wrong clock, caught only by running at scale.**
   The design said a worker never starts a provider call after its lease deadline, measured on its own monotonic clock, and listed "monotonic clocks run at real speed" as an accepted assumption. The first 1M-recipient run happened on a laptop that slept several times mid-send. The Docker VM was suspended, the guest's monotonic clock stopped, and the database and provider clocks moved on. On waking, workers retried under the same key about 50 minutes later, after the provider's 10-minute window had expired: **228 duplicate emails out of 998,291**. The verifier caught it against the provider's log.
   The provider's log showed the same key sent twice, about 50 minutes apart, at the exact moments the machine woke. That pointed to the cause, and a new test reproduced it (it fails without the fix). The fix checks the lease on the database clock immediately before every call. It costs about a third of clean throughput, still 3.4× the target.
6. **Smaller mistakes, caught by running things rather than trusting them:**
   - The seed's `rn % ($2 / $3)` failed at runtime (`operator is not unique: unknown / unknown`). It needed explicit casts.
   - The mock provider's first event-id code had dead loops. Code review caught it before it shipped.
   - A verification query in the chaos tool used invalid `FULL JOIN` syntax. It was replaced.
   - The first chaos run aborted on a 502 from a provider that was still restarting. The fault-setup call now retries like every other client call.
   - `make up` used `docker compose up --wait`, which treats the seed job's normal exit as a failure. It was replaced by `scripts/wait-ready.sh`, which waits for the seed to exit 0 and for both load balancers to answer `/healthz`.
   - The background role used `BYPASSRLS`, which works locally but cannot be granted on Cloud SQL (there is no superuser). Reviewing the Terraform against the migrations caught it. Migration 0004 gives `app_system` explicit permissive policies instead.
   - The first Terraform placed Cloud SQL on a private IP with no VPC peering, and Cloud Run had no route to it. `terraform validate` cannot catch this; reading the resources did. Private service access and Direct VPC egress were added.
