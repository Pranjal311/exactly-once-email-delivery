# Chaos run 1798017594 (2026-12-23T09:19:54Z)
Provider faults: error_rate=0.02 timeout_after_accept=0.05 latency=20ms; webhooks 1-60s, 10% duplicated, 10% out of order
Main campaign 8e15ab72-288a-497c-879e-4f3dc5af1341 (tenant-a/all); create status codes: [200 200 200 200 200 200 200 200 200 200 200 200 200 201 200 200 200 200 200 200]
Sending phase finished in 14m21s with 0 kill -9s
Replayed 2301818 webhook deliveries (all webhooks x2, shuffled); non-2xx: 0
- **PASS** every replayed webhook was accepted (2xx)

## Verification
- **PASS** 20 concurrent duplicate POST /campaigns returned one campaign id
- **PASS** exactly one campaign row created (1)

### Campaign main (8e15ab72-288a-497c-879e-4f3dc5af1341)
  duplicate: recipient 772999 sent 2 times
  duplicate: recipient 774083 sent 2 times
  duplicate: recipient 774064 sent 2 times
  duplicate: recipient 771790 sent 2 times
  duplicate: recipient 772728 sent 2 times
  mismatch: recipient 800585 state=bounced provider=delivered
  mismatch: recipient 812179 state=bounced provider=delivered
  mismatch: recipient 907721 state=complained provider=delivered
  mismatch: recipient 810099 state=bounced provider=delivered
  mismatch: recipient 798019 state=bounced provider=delivered
Final states: bounced=80234 complained=19780 delivered=898049 suppressed=1937; provider emails: 998291
- **PASS** one recipient per list member (1000000 of 1000000)
- **FAIL** no recipient received more than one email (228 duplicates)
- **PASS** every sent/delivered/bounced/complained recipient has exactly one email in the provider log (0 missing)
- **PASS** no suppressed/cancelled/failed recipient was emailed (0 violations)
- **PASS** no provider email without a recipient (0)
- **PASS** no recipient left queued/sending (0)
- **FAIL** final state equals the provider's final outcome for every sent email (25 mismatches)
- **PASS** 1000 contacts unsubscribed during the run (62 had already been emailed before unsubscribing); none was emailed more than one lease after their unsubscribe returned (0 late)
- **PASS** GET /campaigns counters exactly equal a full GROUP BY over recipients

### Campaign cancelled (9eeec98b-eb1a-4b6f-abbe-c04161d7b41c)
Final states: bounced=331 cancelled=5510 complained=96 delivered=3963 suppressed=100; provider emails: 4390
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
- 998291 emails between first and last send: 7182.9s
- **average 139 emails/s**, peak 3597 emails/s (1-second buckets)

**Result: FAILURES** (2 failed checks)
