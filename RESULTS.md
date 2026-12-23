# RESULTS

All runs were against the full local stack (`docker compose up`: 2× api, 2× worker, 2× dispatcher, 2× mock provider, Postgres, Pub/Sub emulator, nginx) on one laptop: Apple M4 Pro, Docker Desktop VM with 12 CPUs and 8 GB. Throughput is measured from the **provider's ground-truth `sent_log`** (first to last email actually sent), not from our own counters.

The raw reports, as produced by `cmd/chaos`, are in [results/](results/).

## Summary

| Run | Recipients | Chaos | Correctness checks | Throughput (avg / peak) |
|---|---|---|---|---|
| **Final chaos run, with the clock fix** ([results/chaos.md](results/chaos.md)) | 100,000 + 10,000 | all of the below | **all passed** | **681/s** / 2,993/s |
| **1M recipients, with the clock fix** ([results/scale-1m.md](results/scale-1m.md)) | 1,000,000 + 10,000 | provider faults, 1,000 unsubscribes, cancel, 20 duplicate POSTs, 2,048,038 webhook replays | **all passed** | **1,375/s** / 3,030/s |
| 1M recipients, first run ([results/scale-1m-before-fix.md](results/scale-1m-before-fix.md)) | 1,000,000 + 10,000 | faults, 1,000 unsubscribes, cancel, 2.3M webhook replays; laptop slept mid-run | **2 checks failed: 228 duplicates** (fixed, see below) | 139/s wall-clock, including sleep / 3,597/s |
| Clean throughput after the fix ([results/throughput-after-fix.md](results/throughput-after-fix.md)) | 100,000 + 10,000 | none (20ms provider latency only) | all passed | **3,439/s** / 4,066/s |
| Clean throughput ([results/throughput.md](results/throughput.md)) | 100,000 + 10,000 | none (20ms provider latency only) | all passed | **5,148/s** / 5,982/s |
| Chaos run before the clock fix ([results/chaos-before-fix.md](results/chaos-before-fix.md)) | 100,000 + 10,000 | all of the below (31 kills, 190,112 replays) | all passed | 926/s / 4,476/s |
| First chaos run, before sender pipelining ([results/chaos-run-1.md](results/chaos-run-1.md)) | 100,000 + 10,000 | all of the below | all passed | 203/s / 1,587/s |

The target is ≥1,000 emails/s. **Without faults the system sustains 3,439/s** (3.4×), and the 1M campaign averaged 1,375/s with provider faults.

**Under continuous `kill -9` chaos the average falls below the target: 681/s** (926/s before the clock fix). That is the cost of the failure handling, not of capacity:
- Each kill of a worker parks its in-flight recipients until their 30s lease expires.
- Each kill of the Pub/Sub emulator drops queued wake-ups until the dispatcher re-kicks them from Postgres.
- The run packs 31 kills into 2 minutes, one every ~4s, so the system is rarely between recoveries.
- Peaks of about 3,000/s between kills show the pipeline itself is not the limit.

A shorter lease (say 10s) would cut the parked time by two thirds, at the cost of more re-claims of slow sends. We kept 30s; it is one config value (`LEASE_DURATION`).

## Final chaos run (with the clock fix): what ran at the same time

Command: `make chaos` (equivalently `scripts/chaos.sh`).

| Required by the assignment | What the run did |
|---|---|
| Campaign of ≥100,000 recipients | tenant-a list `chaos-100k` (100,000 contacts) |
| Kill random processes with `kill -9`, then restart | **31 `docker kill -s KILL`** in 2m0s, one or two containers at a time, chosen from: api-1/2, worker-1/2, dispatcher-1/2, provider-1/2 and the **Pub/Sub emulator**. Each was restarted 0.5–3s later. |
| Force duplicate and concurrent delivery of internal work | `docker-compose.chaos.yml`: workers hand **20%** of Pub/Sub deliveries to a second, concurrent handler; outbox relays publish **20%** of messages twice. This comes on top of Pub/Sub's own redeliveries and the dispatcher's re-kicks. |
| Provider timeout-after-accept at 5% | `timeout_rate=0.05`, plus `error_rate=0.02` (500s) and 20ms latency |
| Replay all webhooks twice, shuffled | **174,144** signed webhook deliveries replayed (every event ×2, shuffled, 64 concurrent); all returned 2xx |
| Concurrent duplicate `POST /campaigns` | 20 concurrent requests with one Idempotency-Key: one `201`, nineteen `200`, one campaign row |
| Unsubscribe random contacts during the run | 500 random contacts of the list, through the API, while sending |
| Cancel a second campaign during the run | tenant-b campaign (10,000 recipients), cancelled 4s after start |

The provider also misbehaved on its own: webhooks 1–60s late, 10% sent twice, 10% out of order, 30% of bounces followed by a stale `delivered`, and complaints after `delivered`.

## Final chaos run: verification

Every recipient was checked against the provider's ground-truth log once all webhooks had been delivered and replayed.

**Main campaign** (100,000 recipients): final states bounced 5,795 · complained 1,422 · delivered 65,526 · suppressed 27,257 (contacts that bounced or complained in earlier runs, plus unsubscribes). The provider log holds **72,743** emails.

| Check | Result |
|---|---|
| One recipient per list member | 100,000 / 100,000 |
| No recipient received more than one email | **0 duplicates** |
| Every sent/delivered/bounced/complained recipient has exactly one email in the provider log | 0 missing |
| No suppressed, cancelled or failed recipient was emailed | 0 violations |
| No provider email without a recipient | 0 |
| No recipient left queued or sending | 0 |
| Final state equals the provider's final outcome for every email (precedence rules under duplicate, out-of-order and replayed webhooks) | 0 mismatches |
| Unsubscribes: no contact emailed more than one lease after their unsubscribe returned | 0 late. 102 of the 500 had already been emailed before they unsubscribed, as expected for a campaign that finishes in under 2 minutes. |
| `GET /campaigns/:id` counters equal a full `GROUP BY` over recipients | exact |

**Cancelled campaign** (10,000 recipients): final states bounced 211 · complained 70 · delivered 2,792 · cancelled 5,724 · suppressed 1,203. The provider log holds 3,073 emails.

| Check | Result |
|---|---|
| No provider send after the cancel committed (provider `sent_at` > `cancelled_at`; both clocks are in the same Docker VM) | **0** |
| Duplicates, missing emails, emails to unsent states, stuck recipients, state mismatches | all 0 |
| Counters equal a full `GROUP BY` | exact |

**Why suppressed is 19,690, not 1,000:** the chaos list is reused across runs, and every bounce and complaint from earlier runs permanently suppressed that contact. That is the system working as specified ("must never be emailed again by that tenant"). Run `make reset && make up` for a pristine data set.

## 1M-recipient run: a real bug, found and fixed

**Command:** `go run ./cmd/chaos -list all -kill=false -unsubscribe=1000`. That is tenant A's full 1,000,000-contact list, with provider faults (2% 500s, 5% timeout-after-accept), 1,000 unsubscribes during sending, a second campaign cancelled mid-run, 20 concurrent duplicate POSTs, and every webhook replayed twice (2,301,818 deliveries, all 2xx).

**Result of the first run ([results/scale-1m-before-fix.md](results/scale-1m-before-fix.md)):**
- **Passed:** 1,000,000 recipients created; none missing; no suppressed or cancelled recipient emailed; 0 sends after cancel; counters exact.
- **Failed:** **228 recipients received two emails** (out of 998,291 sent), and 25 final states disagree with the provider. All of the disagreements are on those same duplicated recipients. Every recipient emailed once has the right state.

**Cause.** The laptop was on battery and slept several times during the run (gaps of 16+ minutes in the progress log). In the provider's log, 227 of the duplicates are the **same key sent twice, about 50 minutes apart**, at the exact moments the machine woke. The remaining one is keys `g0` and `g1` sent 0.1s apart.

Suspending the Docker VM stops the guest's monotonic clock. The worker's local fence ("no call after claim + 25s") therefore believed its lease was fresh, but the database and provider clocks had moved on. It retried under the same key after the provider's 10-minute window had closed, so the provider sent again. The design had listed "monotonic clocks run at real speed" as an assumption; this run broke it.

**Fix:**
- Right before every provider call, the worker confirms on the database clock that it still holds the fencing token with more than 5s of lease left ([send.go:312](internal/send/send.go#L312)). A frozen-and-woken worker now stops, and the next owner reconciles with the provider instead of sending blindly.
- `TestSuspendedWorkerChecksDatabaseClock` reproduces the bug: it fails without the fix (two emails under `r1-g0`) and passes with it.
- **Cost:** one primary-key read per call. The clean 100k run fell from 5,148/s to **3,439/s** (all checks passed, [results/throughput-after-fix.md](results/throughput-after-fix.md)), still 3.4× the target.
- **Residual:** a pause of more than 9 minutes landing in the microseconds between that check and the HTTP request. Nothing on our side can fence it, because the provider can't check our tokens (DESIGN.md §4).

The final 100k chaos run was repeated **with** this fix, and every check passed ([results/chaos.md](results/chaos.md)). The run before the fix ([results/chaos-before-fix.md](results/chaos-before-fix.md)) also passed, because `kill -9` ends a process instead of freezing its clock.

**Rerun with the fix ([results/scale-1m.md](results/scale-1m.md)): all checks passed.**
- 1,000,000 recipients; 888,338 emails, **0 duplicates, 0 missing**, 0 mismatches. Fewer emails than the first run because the first run's bounces and complaints are now suppressed (111,662 `suppressed`).
- The cancelled 10k campaign had 0 sends after `cancelled_at`, and counters were exact.
- 2,048,038 webhooks were replayed, all 2xx.
- Sending took 10m53s, an average of **1,375 emails/s** from the provider's log (3,030/s peak). That is above the 1,000/s target, with no sleep this time.
- **Caveat:** the laptop stayed awake for this run (largest gap in the progress log: 4s), so it shows the fix costs no correctness at 1M. It did not exercise a sleep. The sleep case is covered by `TestSuspendedWorkerChecksDatabaseClock`.

**Throughput at 1M.** The wall-clock average (139/s) is meaningless because it includes the sleeps. While the machine was awake, the progress log shows about 1,100–1,200 emails/s sustained, with a 3,597/s one-second peak. This is lower than at 100k because the 1M expansion and the send pipeline share one Postgres in an 8 GB VM.

## Automated tests

`make test-race`: **16 tests pass** with the race detector:
- 15 failure scenarios in [tests/scenarios_test.go](tests/scenarios_test.go), against a real Postgres through testcontainers;
- the provider dedupe-window test in [mockprovider/provider_test.go](mockprovider/provider_test.go).

## Reproduce

```bash
make up                  # whole stack + seed (≈1 min first time)
make chaos               # final chaos run      -> results/chaos.md
go run ./cmd/chaos -kill=false -timeout-rate=0 -error-rate=0 -unsubscribe=0 \
   -out results/throughput.md   # clean throughput run (on the base compose file, without the chaos override)
make test-race
```
