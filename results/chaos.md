# Chaos run 1798038887 (2026-12-23T15:14:47Z)
Provider faults: error_rate=0.02 timeout_after_accept=0.05 latency=20ms; webhooks 1-60s, 10% duplicated, 10% out of order
Main campaign 02ca90f6-8aec-4cd1-9a2e-c32fb2746e3d (tenant-a/chaos-100k); create status codes: [200 200 200 200 200 200 200 200 200 201 200 200 200 200 200 200 200 200 200 200]
Sending phase finished in 2m0s with 31 kill -9s
Replayed 174144 webhook deliveries (all webhooks x2, shuffled); non-2xx: 0
- **PASS** every replayed webhook was accepted (2xx)

## Verification
- **PASS** 20 concurrent duplicate POST /campaigns returned one campaign id
- **PASS** exactly one campaign row created (1)

### Campaign main (02ca90f6-8aec-4cd1-9a2e-c32fb2746e3d)
Final states: bounced=5795 complained=1422 delivered=65526 suppressed=27257; provider emails: 72743
- **PASS** one recipient per list member (100000 of 100000)
- **PASS** no recipient received more than one email (0 duplicates)
- **PASS** every sent/delivered/bounced/complained recipient has exactly one email in the provider log (0 missing)
- **PASS** no suppressed/cancelled/failed recipient was emailed (0 violations)
- **PASS** no provider email without a recipient (0)
- **PASS** no recipient left queued/sending (0)
- **PASS** final state equals the provider's final outcome for every sent email (0 mismatches)
- **PASS** 500 contacts unsubscribed during the run (102 had already been emailed before unsubscribing); none was emailed more than one lease after their unsubscribe returned (0 late)
- **PASS** GET /campaigns counters exactly equal a full GROUP BY over recipients

### Campaign cancelled (f5e185b8-0d22-4d85-9038-8b0c9e37ff81)
Final states: bounced=211 cancelled=5724 complained=70 delivered=2792 suppressed=1203; provider emails: 3073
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
- 72743 emails between first and last send: 106.8s
- **average 681 emails/s**, peak 2993 emails/s (1-second buckets)

**Result: ALL CHECKS PASSED** (0 failed checks)
