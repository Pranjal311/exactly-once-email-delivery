# Chaos run 1797961978 (2026-12-22T17:52:58Z)
Provider faults: error_rate=0.02 timeout_after_accept=0.05 latency=20ms; webhooks 1-60s, 10% duplicated, 10% out of order
Main campaign b9af0d8a-0b5c-4bb3-8ddd-b41289290347 (tenant-a/chaos-100k); create status codes: [201 200 200 200 200 200 200 200 200 200 200 200 200 200 200 200 200 200 200 200]
Sending phase finished in 8m24s with 131 kill -9s
Replayed 229108 webhook deliveries (all webhooks x2, shuffled); non-2xx: 0
- **PASS** every replayed webhook was accepted (2xx)

## Verification
- **PASS** 20 concurrent duplicate POST /campaigns returned one campaign id
- **PASS** exactly one campaign row created (1)

### Campaign main (b9af0d8a-0b5c-4bb3-8ddd-b41289290347)
Final states: bounced=7973 complained=2056 delivered=89389 suppressed=582; provider emails: 99418
- **PASS** one recipient per list member (100000 of 100000)
- **PASS** no recipient received more than one email (0 duplicates)
- **PASS** every sent/delivered/bounced/complained recipient has exactly one email in the provider log (0 missing)
- **PASS** no suppressed/cancelled/failed recipient was emailed (0 violations)
- **PASS** no provider email without a recipient (0)
- **PASS** no recipient left queued/sending (0)
- **PASS** final state equals the provider's final outcome for every sent email (0 mismatches)
- **PASS** 500 unsubscribed contacts: 17 were already in flight when they unsubscribed; none emailed later than one lease after unsubscribe (0)
- **PASS** GET /campaigns counters exactly equal a full GROUP BY over recipients

### Campaign cancelled (f6e94cc7-41ce-40ee-be55-8ebe56594ac7)
Final states: bounced=31 cancelled=9500 complained=8 delivered=361 suppressed=100; provider emails: 400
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
- 99418 emails between first and last send: 490.1s
- **average 203 emails/s**, peak 1587 emails/s (1-second buckets)

**Result: ALL CHECKS PASSED** (0 failed checks)
