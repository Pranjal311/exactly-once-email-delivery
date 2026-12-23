// Command chaos runs a 100k-recipient campaign against the running docker
// compose stack while injecting every failure the assignment lists, then
// verifies each recipient against the provider's ground-truth log.
//
// All of these run at the same time:
//   - kill -9 random containers (api, worker, dispatcher, provider, pubsub,
//     optionally postgres) and restart them
//   - duplicate + concurrent delivery of internal work (compose chaos
//     override: workers handle 20% of messages twice, relays publish 20% twice)
//   - provider timeout-after-accept at 5% (plus 2% 500s and 20ms latency)
//   - 20 concurrent duplicate POST /campaigns with one Idempotency-Key
//   - random unsubscribes during the run
//   - a second campaign (tenant-b) cancelled mid-run
//
// Afterwards every webhook the provider produced is replayed twice, shuffled.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	apiURL      = flag.String("api", "http://localhost:8080", "API base URL (load balancer)")
	providerURL = flag.String("provider", "http://localhost:8090", "provider base URL (load balancer)")
	dbURL       = flag.String("db", "postgres://postgres:postgres@localhost:5432/emailcamp?sslmode=disable", "app DB (verification only)")
	project     = flag.String("project", "emailcamp", "docker compose project name")
	timeoutRate = flag.Float64("timeout-rate", 0.05, "provider timeout-after-accept rate")
	errorRate   = flag.Float64("error-rate", 0.02, "provider 500 rate")
	kill        = flag.Bool("kill", true, "kill -9 random containers during the run")
	killDBs     = flag.Bool("kill-db", false, "also kill -9 the Postgres containers")
	unsubs      = flag.Int("unsubscribe", 500, "random contacts to unsubscribe during the run")
	out         = flag.String("out", "results/chaos.md", "where to write the report")
	list        = flag.String("list", "chaos-100k", "tenant-a list to send to")
	replay      = flag.Bool("replay", true, "replay every webhook twice, shuffled, after the run")
)

var httpc = &http.Client{Timeout: 150 * time.Second}

type report struct {
	lines []string
	fails int
}

func (r *report) add(format string, a ...any) {
	s := fmt.Sprintf(format, a...)
	r.lines = append(r.lines, s)
	log.Print(s)
}

func (r *report) check(ok bool, format string, a ...any) {
	mark := "PASS"
	if !ok {
		mark = "FAIL"
		r.fails++
	}
	r.add("- **%s** %s", mark, fmt.Sprintf(format, a...))
}

func main() {
	flag.Parse()
	log.SetFlags(log.Ltime)
	ctx := context.Background()
	rep := &report{}
	runID := strconv.FormatInt(time.Now().Unix(), 10)
	rep.add("# Chaos run %s (%s)", runID, time.Now().UTC().Format(time.RFC3339))

	pool, err := pgxpool.New(ctx, *dbURL)
	must(err)
	defer pool.Close()

	mustRetry(func() (int, error) {
		return postCode(*providerURL+"/admin/faults", "", map[string]any{"error_rate": *errorRate, "timeout_rate": *timeoutRate, "latency_ms": 20}, nil)
	})
	rep.add("Provider faults: error_rate=%.2f timeout_after_accept=%.2f latency=20ms; webhooks 1-60s, 10%% duplicated, 10%% out of order", *errorRate, *timeoutRate)

	stopChaos := make(chan struct{})
	var chaosWG sync.WaitGroup
	var kills atomic.Int64
	if *kill {
		chaosWG.Add(1)
		go func() { defer chaosWG.Done(); killer(stopChaos, &kills) }()
	}

	// 1. Concurrent duplicate POST /campaigns.
	body := map[string]any{"tenantId": "tenant-a", "contactListId": *list, "subject": "Chaos " + runID, "body": "Hello from the chaos test"}
	ids := make([]string, 20)
	codes := make([]int, 20)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var resp struct {
				ID string `json:"id"`
			}
			codes[i] = mustRetry(func() (int, error) { return postCode(*apiURL+"/campaigns", "chaos-"+runID, body, &resp) })
			ids[i] = resp.ID
		}(i)
	}
	wg.Wait()
	mainID := ids[0]
	sameID := true
	for _, id := range ids {
		sameID = sameID && id == mainID && id != ""
	}
	start := time.Now()
	rep.add("Main campaign %s (tenant-a/%s); create status codes: %v", mainID, *list, codes)

	// 2. Second campaign on tenant-b, cancelled mid-run.
	var second struct {
		ID string `json:"id"`
	}
	mustRetry(func() (int, error) {
		return postCode(*apiURL+"/campaigns", "chaos-b-"+runID, map[string]any{"tenantId": "tenant-b", "contactListId": "all", "subject": "B " + runID, "body": "b"}, &second)
	})
	var cancelReturned time.Time
	chaosWG.Add(1)
	go func() {
		defer chaosWG.Done()
		time.Sleep(4 * time.Second)
		mustRetry(func() (int, error) {
			return postCode(*apiURL+"/campaigns/"+second.ID+"/cancel", "", map[string]any{"tenantId": "tenant-b"}, nil)
		})
		cancelReturned = time.Now()
		log.Printf("cancelled second campaign %s", second.ID)
	}()

	// 3. Random unsubscribes during the run.
	unsubAt := map[int64]time.Time{}
	var unsubMu sync.Mutex
	chaosWG.Add(1)
	go func() {
		defer chaosWG.Done()
		rows, err := pool.Query(ctx, `SELECT contact_id FROM contact_list_members WHERE tenant_id = 'tenant-a' AND list_id = $1
			ORDER BY random() LIMIT $2`, *list, *unsubs)
		must(err)
		var cids []int64
		for rows.Next() {
			var c int64
			_ = rows.Scan(&c)
			cids = append(cids, c)
		}
		rows.Close()
		for _, c := range cids {
			time.Sleep(time.Duration(rand.IntN(120)) * time.Millisecond)
			mustRetry(func() (int, error) {
				return postCode(fmt.Sprintf("%s/contacts/%d/unsubscribe?tenantId=tenant-a", *apiURL, c), "", nil, nil)
			})
			unsubMu.Lock()
			unsubAt[c] = time.Now()
			unsubMu.Unlock()
		}
	}()

	// Wait until sending is finished.
	for {
		var st string
		var pending int64
		_ = pool.QueryRow(ctx, `SELECT status, (SELECT count(*) FROM recipients WHERE campaign_id = $1 AND state IN ('queued','sending'))
			FROM campaigns WHERE id = $1`, mainID).Scan(&st, &pending)
		log.Printf("main campaign: status=%s pending=%d kills=%d", st, pending, kills.Load())
		if st == "completed" {
			break
		}
		if time.Since(start) > 90*time.Minute {
			rep.check(false, "campaign did not complete within 30 minutes")
			break
		}
		time.Sleep(3 * time.Second)
	}
	sendDone := time.Since(start)
	close(stopChaos)
	chaosWG.Wait()
	restartAll()
	rep.add("Sending phase finished in %s with %d kill -9s", sendDone.Round(time.Second), kills.Load())

	// Wait for the provider to deliver every webhook (1-60s delay + retries).
	waitWebhooks()

	// 4. Replay every webhook twice, shuffled.
	if *replay {
		replayed, bad := replayWebhooks(mainID, second.ID)
		rep.add("Replayed %d webhook deliveries (all webhooks x2, shuffled); non-2xx: %d", replayed, bad)
		rep.check(bad == 0, "every replayed webhook was accepted (2xx)")
	}

	// ---- Verification against ground truth ----
	rep.add("\n## Verification")
	rep.check(sameID, "20 concurrent duplicate POST /campaigns returned one campaign id")
	var nCampaigns int
	must(pool.QueryRow(ctx, `SELECT count(*) FROM campaigns WHERE tenant_id = 'tenant-a' AND subject = $1`, "Chaos "+runID).Scan(&nCampaigns))
	rep.check(nCampaigns == 1, "exactly one campaign row created (%d)", nCampaigns)

	verifyCampaign(ctx, pool, rep, mainID, "main", unsubAt, time.Time{})
	verifyCampaign(ctx, pool, rep, second.ID, "cancelled", nil, cancelReturned)
	throughput(ctx, rep, mainID)

	rep.add("\n**Result: %s** (%d failed checks)", map[bool]string{true: "ALL CHECKS PASSED", false: "FAILURES"}[rep.fails == 0], rep.fails)
	must(os.MkdirAll("results", 0o755))
	must(os.WriteFile(*out, []byte(strings.Join(rep.lines, "\n")+"\n"), 0o644))
	log.Printf("report written to %s", *out)
	if rep.fails > 0 {
		os.Exit(1)
	}
}

type sentRow struct {
	Ref          string    `json:"ref"`
	FinalOutcome string    `json:"final_outcome"`
	SentAt       time.Time `json:"sent_at"`
	Key          string    `json:"idempotency_key"`
}

func sentLog(campaignID string) []sentRow {
	resp, err := httpc.Get(*providerURL + "/admin/sent-log?campaign_id=" + campaignID)
	must(err)
	defer resp.Body.Close()
	var rows []sentRow
	dec := json.NewDecoder(resp.Body)
	for dec.More() {
		var r sentRow
		must(dec.Decode(&r))
		rows = append(rows, r)
	}
	return rows
}

func verifyCampaign(ctx context.Context, pool *pgxpool.Pool, rep *report, id, label string, unsubAt map[int64]time.Time, cancelReturned time.Time) {
	rep.add("\n### Campaign %s (%s)", label, id)
	sends := map[string][]sentRow{}
	for _, r := range sentLog(id) {
		sends[r.Ref] = append(sends[r.Ref], r)
	}
	rows, err := pool.Query(ctx, `SELECT id, contact_id, state FROM recipients WHERE campaign_id = $1`, id)
	must(err)
	type rec struct {
		id, contact int64
		state       string
	}
	var recs []rec
	for rows.Next() {
		var r rec
		must(rows.Scan(&r.id, &r.contact, &r.state))
		recs = append(recs, r)
	}
	rows.Close()

	var listSize int64
	must(pool.QueryRow(ctx, `SELECT count(*) FROM contact_list_members m JOIN campaigns c ON c.tenant_id = m.tenant_id AND c.list_id = m.list_id WHERE c.id = $1`, id).Scan(&listSize))
	states := map[string]int{}
	var dup, sentWithout, unsentWith, mismatch, stuck, unsubSent, unsubLate int
	known := map[string]bool{}
	for _, r := range recs {
		states[r.state]++
		k := strconv.FormatInt(r.id, 10)
		known[k] = true
		n := len(sends[k])
		if n > 1 {
			dup++
			if dup <= 5 {
				rep.add("  duplicate: recipient %s sent %d times", k, n)
			}
		}
		switch r.state {
		case "sent", "delivered", "bounced", "complained":
			if n == 0 {
				sentWithout++
			} else if r.state != "sent" && r.state != sends[k][0].FinalOutcome {
				mismatch++
				if mismatch <= 5 {
					rep.add("  mismatch: recipient %s state=%s provider=%s", k, r.state, sends[k][0].FinalOutcome)
				}
			} else if r.state == "sent" {
				mismatch++ // after all webhooks every sent email has an outcome
			}
		case "queued", "sending":
			stuck++
		default: // suppressed, cancelled, failed
			if n > 0 {
				unsentWith++
				if unsentWith <= 5 {
					rep.add("  unsent-but-sent: recipient %s state=%s provider sends=%d", k, r.state, n)
				}
			}
		}
		if t, ok := unsubAt[r.contact]; ok && n > 0 {
			unsubSent++
			if sends[k][0].SentAt.After(t.Add(30 * time.Second)) { // > one lease after unsubscribe returned
				unsubLate++
			}
		}
	}
	var orphan int
	for k := range sends {
		if !known[k] {
			orphan++
		}
	}
	var cancelledAt *time.Time
	_ = pool.QueryRow(ctx, `SELECT cancelled_at FROM campaigns WHERE id = $1`, id).Scan(&cancelledAt)
	var afterCancel int
	if cancelledAt != nil {
		for _, rs := range sends {
			for _, s := range rs {
				if s.SentAt.After(*cancelledAt) {
					afterCancel++
				}
			}
		}
	}

	keys := make([]string, 0, len(states))
	for k := range states {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, states[k]))
	}
	rep.add("Final states: %s; provider emails: %d", strings.Join(parts, " "), countAll(sends))
	rep.check(int64(len(recs)) == listSize, "one recipient per list member (%d of %d)", len(recs), listSize)
	rep.check(dup == 0, "no recipient received more than one email (%d duplicates)", dup)
	rep.check(sentWithout == 0, "every sent/delivered/bounced/complained recipient has exactly one email in the provider log (%d missing)", sentWithout)
	rep.check(unsentWith == 0, "no suppressed/cancelled/failed recipient was emailed (%d violations)", unsentWith)
	rep.check(orphan == 0, "no provider email without a recipient (%d)", orphan)
	rep.check(stuck == 0, "no recipient left queued/sending (%d)", stuck)
	rep.check(mismatch == 0, "final state equals the provider's final outcome for every sent email (%d mismatches)", mismatch)
	if unsubAt != nil {
		rep.check(unsubLate == 0, "%d contacts unsubscribed during the run (%d had already been emailed before unsubscribing); none was emailed more than one lease after their unsubscribe returned (%d late)", len(unsubAt), unsubSent, unsubLate)
	}
	if !cancelReturned.IsZero() {
		rep.check(cancelledAt != nil && afterCancel == 0, "no provider send after cancel committed (%d sends after cancelled_at)", afterCancel)
	}
	var bad int
	must(pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT state, count(*) n FROM recipients WHERE campaign_id = $1 GROUP BY state) a
		FULL JOIN (SELECT state, sum(n) n FROM campaign_counters WHERE campaign_id = $1 GROUP BY state HAVING sum(n) <> 0) b USING (state)
		WHERE a.n IS DISTINCT FROM b.n`, id).Scan(&bad))
	rep.check(bad == 0, "GET /campaigns counters exactly equal a full GROUP BY over recipients")
}

func countAll(m map[string][]sentRow) int {
	n := 0
	for _, v := range m {
		n += len(v)
	}
	return n
}

func throughput(_ context.Context, rep *report, id string) {
	rows := sentLog(id)
	if len(rows) == 0 {
		return
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].SentAt.Before(rows[j].SentAt) })
	first, last := rows[0].SentAt, rows[len(rows)-1].SentAt
	perSec := map[int64]int{}
	for _, r := range rows {
		perSec[r.SentAt.Unix()]++
	}
	peak := 0
	for _, n := range perSec {
		peak = max(peak, n)
	}
	secs := last.Sub(first).Seconds()
	rep.add("\n## Throughput (main campaign, from the provider's ground-truth log)")
	rep.add("- %d emails between first and last send: %.1fs", len(rows), secs)
	rep.add("- **average %.0f emails/s**, peak %d emails/s (1-second buckets)", float64(len(rows))/secs, peak)
}

func waitWebhooks() {
	for i := 0; i < 1200; i++ {
		var st struct {
			Pending int64 `json:"webhooks_pending"`
		}
		if err := get(*providerURL+"/admin/stats", &st); err == nil {
			log.Printf("provider webhooks pending: %d", st.Pending)
			if st.Pending == 0 {
				time.Sleep(3 * time.Second)
				return
			}
		}
		time.Sleep(3 * time.Second)
	}
}

type hook struct {
	Body      string `json:"body"`
	Timestamp int64  `json:"ts"`
	Signature string `json:"signature"`
}

func replayWebhooks(ids ...string) (int, int) {
	var all []hook
	for _, id := range ids {
		resp, err := httpc.Get(*providerURL + "/admin/webhooks?campaign_id=" + id)
		must(err)
		dec := json.NewDecoder(resp.Body)
		for dec.More() {
			var h hook
			must(dec.Decode(&h))
			all = append(all, h, h) // twice
		}
		resp.Body.Close()
	}
	rand.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	var bad atomic.Int64
	work := make(chan hook)
	var wg sync.WaitGroup
	for w := 0; w < 64; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for h := range work {
				code := mustRetry(func() (int, error) {
					req, _ := http.NewRequest(http.MethodPost, *apiURL+"/webhooks/provider", strings.NewReader(h.Body))
					req.Header.Set("X-Provider-Timestamp", strconv.FormatInt(h.Timestamp, 10))
					req.Header.Set("X-Provider-Signature", h.Signature)
					resp, err := httpc.Do(req)
					if err != nil {
						return 0, err
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					return resp.StatusCode, nil
				})
				if code < 200 || code > 299 {
					bad.Add(1)
				}
			}
		}()
	}
	for _, h := range all {
		work <- h
	}
	close(work)
	wg.Wait()
	return len(all), int(bad.Load())
}

// ---- process chaos ----

var victims = []string{"api-1", "api-2", "worker-1", "worker-2", "dispatcher-1", "dispatcher-2", "provider-1", "provider-2", "pubsub"}

func container(svc string) string { return *project + "-" + svc + "-1" }

func killer(stop <-chan struct{}, kills *atomic.Int64) {
	pool := append([]string(nil), victims...)
	if *killDBs {
		pool = append(pool, "app-db", "provider-db")
	}
	for {
		select {
		case <-stop:
			return
		case <-time.After(time.Duration(2000+rand.IntN(3000)) * time.Millisecond):
		}
		n := 1 + rand.IntN(2) // sometimes two at once
		var picked []string
		for i := 0; i < n; i++ {
			picked = append(picked, pool[rand.IntN(len(pool))])
		}
		for _, v := range picked {
			if err := exec.Command("docker", "kill", "-s", "KILL", container(v)).Run(); err == nil {
				kills.Add(1)
				log.Printf("kill -9 %s", v)
			}
		}
		time.Sleep(time.Duration(500+rand.IntN(2500)) * time.Millisecond)
		for _, v := range picked {
			_ = exec.Command("docker", "start", container(v)).Run()
		}
	}
}

func restartAll() {
	for _, v := range append(victims, "app-db", "provider-db") {
		_ = exec.Command("docker", "start", container(v)).Run()
	}
}

// ---- HTTP helpers ----

func postCode(url, idemKey string, body any, out any) (int, error) {
	var rdr io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(http.MethodPost, url, rdr)
	req.Header.Set("Content-Type", "application/json")
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := httpc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	rb, _ := io.ReadAll(resp.Body)
	if out != nil && resp.StatusCode < 300 {
		_ = json.Unmarshal(rb, out)
	}
	return resp.StatusCode, nil
}

func get(url string, out any) error {
	resp, err := httpc.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(out)
}

// mustRetry retries like a real client: on network errors and 5xx (every
// endpoint is idempotent, so retrying is always safe).
func mustRetry(fn func() (int, error)) int {
	backoff := 200 * time.Millisecond
	for attempt := 0; ; attempt++ {
		code, err := fn()
		if err == nil && code < 500 {
			return code
		}
		if attempt > 60 {
			log.Fatalf("request kept failing: code=%d err=%v", code, err)
		}
		time.Sleep(backoff)
		backoff = min(backoff*2, 3*time.Second)
	}
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
