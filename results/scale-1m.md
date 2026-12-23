# Chaos run 1798025869 (2026-12-23T11:37:49Z)
Provider faults: error_rate=0.02 timeout_after_accept=0.05 latency=20ms; webhooks 1-60s, 10% duplicated, 10% out of order
Main campaign 2ec5b196-1fff-4201-9c45-8c546eb2dad7 (tenant-a/all); create status codes: [200 200 200 200 200 200 200 200 201 200 200 200 200 200 200 200 200 200 200 200]
Sending phase finished in 10m53s with 0 kill -9s
Replayed 2048038 webhook deliveries (all webhooks x2, shuffled); non-2xx: 0
- **PASS** every replayed webhook was accepted (2xx)

## Verification
- **PASS** 20 concurrent duplicate POST /campaigns returned one campaign id
- **PASS** exactly one campaign row created (1)

### Campaign main (2ec5b196-1fff-4201-9c45-8c546eb2dad7)
Final states: bounced=71038 complained=17940 delivered=799360 suppressed=111662; provider emails: 888338
- **PASS** one recipient per list member (1000000 of 1000000)
- **PASS** no recipient received more than one email (0 duplicates)
- **PASS** every sent/delivered/bounced/complained recipient has exactly one email in the provider log (0 missing)
- **PASS** no suppressed/cancelled/failed recipient was emailed (0 violations)
- **PASS** no provider email without a recipient (0)
- **PASS** no recipient left queued/sending (0)
- **PASS** final state equals the provider's final outcome for every sent email (0 mismatches)
- **PASS** 1000 contacts unsubscribed during the run (50 had already been emailed before unsubscribing); none was emailed more than one lease after their unsubscribe returned (0 late)
- **PASS** GET /campaigns counters exactly equal a full GROUP BY over recipients

### Campaign cancelled (48e42cee-35ef-4b8a-8d30-e5dfa6968c0d)
Final states: bounced=275 cancelled=5934 complained=62 delivered=2863 suppressed=866; provider emails: 3200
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
- 888338 emails between first and last send: 646.1s
- **average 1375 emails/s**, peak 3030 emails/s (1-second buckets)

**Result: ALL CHECKS PASSED** (0 failed checks)
