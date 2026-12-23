# Chaos run 1798025738 (2026-12-23T11:35:38Z)
Provider faults: error_rate=0.00 timeout_after_accept=0.00 latency=20ms; webhooks 1-60s, 10% duplicated, 10% out of order
Main campaign 52db882f-cc35-4271-900e-d773253c1d17 (tenant-a/chaos-100k); create status codes: [200 200 200 200 200 200 200 200 200 200 200 200 200 200 200 200 200 200 200 201]
Sending phase finished in 30s with 0 kill -9s

## Verification
- **PASS** 20 concurrent duplicate POST /campaigns returned one campaign id
- **PASS** exactly one campaign row created (1)

### Campaign main (52db882f-cc35-4271-900e-d773253c1d17)
Final states: bounced=7080 complained=1758 delivered=81050 suppressed=10112; provider emails: 89888
- **PASS** one recipient per list member (100000 of 100000)
- **PASS** no recipient received more than one email (0 duplicates)
- **PASS** every sent/delivered/bounced/complained recipient has exactly one email in the provider log (0 missing)
- **PASS** no suppressed/cancelled/failed recipient was emailed (0 violations)
- **PASS** no provider email without a recipient (0)
- **PASS** no recipient left queued/sending (0)
- **PASS** final state equals the provider's final outcome for every sent email (0 mismatches)
- **PASS** 0 contacts unsubscribed during the run (0 had already been emailed before unsubscribing); none was emailed more than one lease after their unsubscribe returned (0 late)
- **PASS** GET /campaigns counters exactly equal a full GROUP BY over recipients

### Campaign cancelled (4f6ef023-3d00-4a71-ae24-93521ed5b2e4)
Final states: bounced=249 cancelled=6010 complained=90 delivered=3124 suppressed=527; provider emails: 3463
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
- 89888 emails between first and last send: 26.1s
- **average 3439 emails/s**, peak 4066 emails/s (1-second buckets)

**Result: ALL CHECKS PASSED** (0 failed checks)
