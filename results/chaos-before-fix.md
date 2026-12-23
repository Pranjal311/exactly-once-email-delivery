# Chaos run 1797963342 (2026-12-22T18:15:42Z)
Provider faults: error_rate=0.02 timeout_after_accept=0.05 latency=20ms; webhooks 1-60s, 10% duplicated, 10% out of order
Main campaign daeced8f-4a94-4097-845c-97c0f1633508 (tenant-a/chaos-100k); create status codes: [200 200 200 200 200 200 200 200 200 201 200 200 200 200 200 200 200 200 200 200]
Sending phase finished in 1m51s with 31 kill -9s
Replayed 190112 webhook deliveries (all webhooks x2, shuffled); non-2xx: 0
- **PASS** every replayed webhook was accepted (2xx)

## Verification
- **PASS** 20 concurrent duplicate POST /campaigns returned one campaign id
- **PASS** exactly one campaign row created (1)

### Campaign main (daeced8f-4a94-4097-845c-97c0f1633508)
Final states: bounced=6247 complained=1537 delivered=72526 suppressed=19690; provider emails: 80310
- **PASS** one recipient per list member (100000 of 100000)
- **PASS** no recipient received more than one email (0 duplicates)
- **PASS** every sent/delivered/bounced/complained recipient has exactly one email in the provider log (0 missing)
- **PASS** no suppressed/cancelled/failed recipient was emailed (0 violations)
- **PASS** no provider email without a recipient (0)
- **PASS** no recipient left queued/sending (0)
- **PASS** final state equals the provider's final outcome for every sent email (0 mismatches)
- **PASS** 500 contacts unsubscribed during the run (143 had already been emailed before unsubscribing); none was emailed more than one lease after their unsubscribe returned (0 late)
- **PASS** GET /campaigns counters exactly equal a full GROUP BY over recipients

### Campaign cancelled (826cbb49-ff61-4acf-a69b-6c40f87c4069)
Final states: bounced=202 cancelled=6300 complained=56 delivered=2294 suppressed=1148; provider emails: 2552
- **PASS** one recipient per list member (10000 of 10000)
- **PASS** no recipient received more than one email (0 duplicates)
- **PASS** every sent/delivered/bounced/complained recipient has exactly one email in the provider log (0 missing)
- **PASS** no suppressed/cancelled/failed recipient was emailed (0 violations)
- **PASS** no provider email without a recipient (0)
- **PASS** no recipient left queued/sending (0)
- **PASS** final state equals the provider's final outcome for every sent email (0 mismatches)
- **PASS** no provider send after cancel committed (0 sends after cancelled_at)
- **PASS** GET /campaigns counters exactly equal a full GROUP BY over recipients

## Throughput (main campaign, from the provider's ground-truth log)
- 80310 emails between first and last send: 86.8s
- **average 926 emails/s**, peak 4476 emails/s (1-second buckets)

**Result: ALL CHECKS PASSED** (0 failed checks)
