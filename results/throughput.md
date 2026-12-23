# Chaos run 1797963140 (2026-12-22T18:12:20Z)
Provider faults: error_rate=0.00 timeout_after_accept=0.00 latency=20ms; webhooks 1-60s, 10% duplicated, 10% out of order
Main campaign 743984e5-44c0-4d57-8051-8dfd3ed175a9 (tenant-a/chaos-100k); create status codes: [200 200 200 200 201 200 200 200 200 200 200 200 200 200 200 200 200 200 200 200]
Sending phase finished in 18s with 0 kill -9s
Replayed 227304 webhook deliveries (all webhooks x2, shuffled); non-2xx: 0
- **PASS** every replayed webhook was accepted (2xx)

## Verification
- **PASS** 20 concurrent duplicate POST /campaigns returned one campaign id
- **PASS** exactly one campaign row created (1)

### Campaign main (743984e5-44c0-4d57-8051-8dfd3ed175a9)
Final states: bounced=7022 complained=1787 delivered=80569 suppressed=10622; provider emails: 89378
- **PASS** one recipient per list member (100000 of 100000)
- **PASS** no recipient received more than one email (0 duplicates)
- **PASS** every sent/delivered/bounced/complained recipient has exactly one email in the provider log (0 missing)
- **PASS** no suppressed/cancelled/failed recipient was emailed (0 violations)
- **PASS** no provider email without a recipient (0)
- **PASS** no recipient left queued/sending (0)
- **PASS** final state equals the provider's final outcome for every sent email (0 mismatches)
- **PASS** 0 unsubscribed contacts: 0 were already in flight when they unsubscribed; none emailed later than one lease after unsubscribe (0)
- **PASS** GET /campaigns counters exactly equal a full GROUP BY over recipients

### Campaign cancelled (5811c570-72b9-4561-883e-952dc28c0478)
Final states: bounced=807 cancelled=290 complained=202 delivered=8562 suppressed=139; provider emails: 9571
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
- 89378 emails between first and last send: 17.4s
- **average 5148 emails/s**, peak 5982 emails/s (1-second buckets)

**Result: ALL CHECKS PASSED** (0 failed checks)
