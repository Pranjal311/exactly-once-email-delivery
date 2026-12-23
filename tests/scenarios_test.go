package tests

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"emailcamp/internal/campaign"
	"emailcamp/internal/db"
	"emailcamp/internal/outbox"
	"emailcamp/internal/providerclient"
	"emailcamp/internal/queue"
	"emailcamp/internal/testutil"
)

// TestWorkedExample reproduces the assignment's A–E table end to end.
func TestWorkedExample(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	tenant, c := h.env.Tenant(t, 5)
	A, B, C, D, E := c[0], c[1], c[2], c[3], c[4]
	h.env.Suppress(t, tenant, E) // E unsubscribed last week

	id := h.create(t, tenant)
	rC := h.env.RecipientID(t, id, C)

	// D unsubscribes before their email is sent.
	_, err := h.svc.Unsubscribe(ctx, tenant, ref(D))
	require.NoError(t, err)

	// C: the provider accepts the email, then the sending process dies before
	// it can record anything (runtime.Goexit unwinds the goroutine exactly
	// like a crash would: no result write, no lease release).
	var crashed atomic.Bool
	h.fp.Hook = func(r string, call int) {
		if r == ref(rC) && crashed.CompareAndSwap(false, true) {
			runtime.Goexit()
		}
	}
	lease := 600 * time.Millisecond
	h.sendAll(t, h.sender("w1", lease), id)
	assert.Equal(t, "sending", h.env.States(t, id)[C], "C stays in flight after the crash")

	// After the lease expires, another worker picks C up and sends "again"
	// with the same idempotency key: the provider deduplicates.
	time.Sleep(lease + 100*time.Millisecond)
	h.sendAll(t, h.sender("w2", lease), id)

	rA, rB := h.env.RecipientID(t, id, A), h.env.RecipientID(t, id, B)
	now := time.Now()
	h.webhook(t, rA, h.msgID(t, rA), "delivered", now, "")
	h.webhook(t, rB, h.msgID(t, rB), "bounced", now, "")
	h.webhook(t, rB, h.msgID(t, rB), "delivered", now.Add(-time.Second), "") // late, stale
	h.webhook(t, rC, h.msgID(t, rC), "delivered", now, "")

	states := h.env.States(t, id)
	assert.Equal(t, map[int64]string{A: "delivered", B: "bounced", C: "delivered", D: "suppressed", E: "suppressed"}, states)

	got, err := h.svc.Get(ctx, tenant, id)
	require.NoError(t, err)
	assert.EqualValues(t, 2, got.Counts["delivered"])
	assert.EqualValues(t, 1, got.Counts["bounced"])
	assert.EqualValues(t, 2, got.Counts["suppressed"])
	h.env.AssertCountersExact(t, id)

	// Ground truth: exactly one email each for A, B, C; none for D, E.
	counts := h.fp.CountByRef()
	assert.Equal(t, 1, counts[ref(rA)])
	assert.Equal(t, 1, counts[ref(rB)])
	assert.Equal(t, 1, counts[ref(rC)], "C must be in the provider log exactly once")
	assert.Len(t, h.fp.Sent(), 3)
}

func TestCreateIdempotency(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	tenant, _ := h.env.Tenant(t, 3)
	req := campaign.CreateRequest{TenantID: tenant, ContactListID: "all", Subject: "s", Body: "b"}

	first, replay, err := h.svc.Create(ctx, req, "key-1")
	require.NoError(t, err)
	assert.False(t, replay)

	again, replay, err := h.svc.Create(ctx, req, "key-1")
	require.NoError(t, err)
	assert.True(t, replay)
	assert.Equal(t, first.ID, again.ID)

	changed := req
	changed.Body = "different"
	_, _, err = h.svc.Create(ctx, changed, "key-1")
	assert.ErrorIs(t, err, campaign.ErrIdempotencyMismatch)

	// The same key in another tenant is a different key.
	other, _ := h.env.Tenant(t, 1)
	otherReq := req
	otherReq.TenantID = other
	o, replay, err := h.svc.Create(ctx, otherReq, "key-1")
	require.NoError(t, err)
	assert.False(t, replay)
	assert.NotEqual(t, first.ID, o.ID)
}

func TestCreateConcurrentDuplicates(t *testing.T) {
	h := newHarness(t)
	tenant, _ := h.env.Tenant(t, 3)
	req := campaign.CreateRequest{TenantID: tenant, ContactListID: "all", Subject: "s", Body: "b"}
	const n = 50
	ids := make([]string, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, _, err := h.svc.Create(context.Background(), req, "dup-key")
			ids[i], errs[i] = c.ID, err
		}(i)
	}
	wg.Wait()
	for i := 0; i < n; i++ {
		require.NoError(t, errs[i])
		assert.Equal(t, ids[0], ids[i])
	}
	var campaigns, expandMsgs int
	require.NoError(t, h.env.Admin.QueryRow(context.Background(),
		`SELECT count(*) FROM campaigns WHERE tenant_id = $1`, tenant).Scan(&campaigns))
	require.NoError(t, h.env.Admin.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox WHERE payload->>'campaign_id' = $1`, ids[0]).Scan(&expandMsgs))
	assert.Equal(t, 1, campaigns, "exactly one campaign")
	assert.Equal(t, 1, expandMsgs, "exactly one expand job")
}

// Duplicate and concurrent delivery of internal work: 4 workers each process
// every chunk twice at the same time.
func TestConcurrentDuplicateChunkDelivery(t *testing.T) {
	h := newHarness(t)
	tenant, _ := h.env.Tenant(t, 1500)
	id := h.create(t, tenant)
	chunks := h.chunks(t, id)
	require.Len(t, chunks, 15)

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		s := h.sender(fmt.Sprintf("w%d", w), 10*time.Second)
		for _, c := range chunks {
			for dup := 0; dup < 2; dup++ {
				wg.Add(1)
				go func(c int) {
					defer wg.Done()
					assert.NoError(t, s.ProcessChunk(context.Background(), id, c))
				}(c)
			}
		}
	}
	wg.Wait()

	counts := h.fp.CountByRef()
	assert.Len(t, counts, 1500)
	for r, n := range counts {
		if n != 1 {
			t.Errorf("recipient %s sent %d times", r, n)
		}
	}
	got := h.env.AssertCountersExact(t, id)
	assert.EqualValues(t, 1500, got["sent"])
}

// A worker that lost its lease (paused/partitioned) resumes late: its write
// is fenced off and the provider still sends exactly one email.
func TestZombieWorkerIsFenced(t *testing.T) {
	h := newHarness(t)
	tenant, c := h.env.Tenant(t, 1)
	id := h.create(t, tenant)
	rid := h.env.RecipientID(t, id, c[0])

	// Worker 1's provider call hangs (accepted, no response).
	h.fp.Script(func(_, _ string, call int) testutil.Action {
		if call == 1 {
			return testutil.Block
		}
		return testutil.OK
	})
	lease := 800 * time.Millisecond
	zombieDone := make(chan struct{})
	go func() {
		defer close(zombieDone)
		// Worker 1 uses a long request timeout: it stays blocked past its lease.
		s := h.sender("zombie", lease)
		s.Cfg.RequestTimeout = 10 * time.Second
		_ = s.ProcessChunk(context.Background(), id, 0)
	}()
	testutil.Eventually(t, 2*time.Second, func() bool { return len(h.fp.Sent()) == 1 }, "first send accepted")

	time.Sleep(lease + 200*time.Millisecond)
	h.sendAll(t, h.sender("rescuer", 5*time.Second), id) // reclaims, same key → dedupe
	assert.Equal(t, "sent", h.env.States(t, id)[c[0]])

	var token int64
	require.NoError(t, h.env.Admin.QueryRow(context.Background(), `SELECT lease_token FROM recipients WHERE id = $1`, rid).Scan(&token))
	assert.EqualValues(t, 2, token, "rescuer holds the newer fencing token")

	h.fp.Release() // zombie finally gets its 200 and tries to write
	<-zombieDone
	assert.Equal(t, "sent", h.env.States(t, id)[c[0]])
	assert.Len(t, h.fp.Sent(), 1, "exactly one email in the provider log")
}

// A suspended VM freezes the worker's monotonic clock, so its local fence
// still believes the lease is fresh when it wakes. Found by the 1M run on a
// laptop that slept mid-send: the worker retried under the same key after
// the provider's window had expired. The worker must confirm its lease on
// the database clock before every call.
func TestSuspendedWorkerChecksDatabaseClock(t *testing.T) {
	h := newHarness(t)
	tenant, c := h.env.Tenant(t, 1)
	id := h.create(t, tenant)
	rid := h.env.RecipientID(t, id, c[0])

	h.fp.Script(func(_, _ string, call int) testutil.Action {
		if call == 1 {
			return testutil.TimeoutAfterAccept
		}
		return testutil.OK
	})
	// While the first call is "in flight", the machine sleeps for 50 minutes:
	// the database and provider clocks move on, the worker's does not.
	h.fp.Hook = func(_ string, call int) {
		if call != 1 {
			return
		}
		_, err := h.env.Admin.Exec(context.Background(), `
			UPDATE recipients SET lease_until = now() - interval '49 minutes',
			       first_attempt_at = now() - interval '50 minutes' WHERE id = $1`, rid)
		require.NoError(t, err)
		h.fp.ExpireKeys()
	}
	s := h.sender("sleeper", 30*time.Second)
	_ = s.ProcessChunk(context.Background(), id, 0)
	h.fp.Hook = nil
	assert.Len(t, h.fp.Sent(), 1, "the woken worker must not retry after its lease expired")

	// Another worker reclaims, sees the old first attempt and reconciles.
	h.sendAll(t, h.sender("rescuer", 5*time.Second), id)
	assert.Equal(t, "sent", h.env.States(t, id)[c[0]])
	assert.Len(t, h.fp.Sent(), 1, "exactly one email in the provider log")
}

// Timeout after accept, retried inside the dedupe window: no duplicate.
func TestTimeoutAfterAcceptRetriesSafely(t *testing.T) {
	h := newHarness(t)
	tenant, _ := h.env.Tenant(t, 200)
	id := h.create(t, tenant)
	h.fp.Script(func(_, _ string, call int) testutil.Action {
		if call == 1 {
			return testutil.TimeoutAfterAccept
		}
		return testutil.OK
	})
	h.sendAll(t, h.sender("w", 5*time.Second), id)
	for r, n := range h.fp.CountByRef() {
		require.Equal(t, 1, n, "recipient %s", r)
	}
	assert.Len(t, h.fp.Sent(), 200)
	assert.EqualValues(t, 200, h.env.AssertCountersExact(t, id)["sent"])
}

// The hard question: picked up again after the provider's dedupe window.
func TestUncertainWindow(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T, h *harness) (string, int64, int64) {
		tenant, c := h.env.Tenant(t, 1)
		id := h.create(t, tenant)
		rid := h.env.RecipientID(t, id, c[0])
		// Crash state: in flight, lease long expired, first attempt 20 min ago.
		_, err := h.env.Admin.Exec(ctx, `UPDATE recipients SET state = 'sending', lease_owner = 'dead',
			lease_until = now() - interval '19 minutes', lease_token = 1, claims = 1,
			first_attempt_at = now() - interval '20 minutes' WHERE id = $1`, rid)
		require.NoError(t, err)
		return id, rid, c[0]
	}

	t.Run("provider did send: adopt, never resend", func(t *testing.T) {
		h := newHarness(t)
		id, rid, contact := setup(t, h)
		// The lost attempt reached the provider 20 minutes ago.
		_, err := h.fp.Send(ctx, "r"+ref(rid)+"-g0", testProviderReq(rid))
		require.NoError(t, err)
		h.fp.ExpireKeys() // dedupe window is over: a blind resend WOULD duplicate

		h.sendAll(t, h.sender("w", 5*time.Second), id)
		assert.Equal(t, "sent", h.env.States(t, id)[contact])
		assert.Equal(t, 1, h.fp.CountByRef()[ref(rid)], "no second email")
	})

	t.Run("provider never sent: resend under a new key", func(t *testing.T) {
		h := newHarness(t)
		id, rid, contact := setup(t, h)
		h.sendAll(t, h.sender("w", 5*time.Second), id)
		assert.Equal(t, "sent", h.env.States(t, id)[contact])
		sent := h.fp.Sent()
		require.Len(t, sent, 1)
		assert.Equal(t, "r"+ref(rid)+"-g1", sent[0].Key, "new idempotency generation")
	})
}

// After cancel returns, no new email reaches the provider.
func TestCancelStopsSends(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	tenant, _ := h.env.Tenant(t, 3000)
	id := h.create(t, tenant)

	h.fp.Script(func(_, _ string, _ int) testutil.Action {
		time.Sleep(3 * time.Millisecond)
		return testutil.OK
	})
	runCtx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for w := 0; w < 2; w++ {
		s := h.sender(fmt.Sprintf("w%d", w), 2*time.Second)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for runCtx.Err() == nil {
				for _, c := range h.chunks(t, id) {
					_ = s.ProcessChunk(runCtx, id, c)
				}
			}
		}()
	}
	testutil.Eventually(t, 10*time.Second, func() bool { return len(h.fp.Sent()) > 300 }, "sending under way")
	_, err := h.svc.Cancel(ctx, tenant, id)
	require.NoError(t, err)
	cancelledAt := time.Now()
	sentAtCancel := len(h.fp.Sent())

	time.Sleep(500 * time.Millisecond) // workers keep trying
	stop()
	wg.Wait()
	for _, s := range h.fp.Sent() {
		require.False(t, s.At.After(cancelledAt), "email %s sent after cancel returned", s.MessageID)
	}
	assert.Equal(t, sentAtCancel, len(h.fp.Sent()))
	require.Less(t, sentAtCancel, 3000)

	// Dispatcher moves the remaining queued rows to cancelled.
	h.dispatcher().Tick(ctx)
	got := h.env.AssertCountersExact(t, id)
	assert.Zero(t, got["queued"])
	assert.EqualValues(t, 3000, got["sent"]+got["cancelled"])
	assert.EqualValues(t, len(h.fp.Sent()), got["sent"])

	// Idempotent.
	_, err = h.svc.Cancel(ctx, tenant, id)
	require.NoError(t, err)
}

func TestWebhookRules(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	tenant, c := h.env.Tenant(t, 3)
	id := h.create(t, tenant)
	h.sendAll(t, h.sender("w", 5*time.Second), id)
	r0, r1, r2 := h.env.RecipientID(t, id, c[0]), h.env.RecipientID(t, id, c[1]), h.env.RecipientID(t, id, c[2])
	now := time.Now()

	// Duplicate event id: applied once.
	assert.EqualValues(t, "applied", h.webhook(t, r0, h.msgID(t, r0), "delivered", now, "evt-dup"))
	assert.EqualValues(t, "duplicate", h.webhook(t, r0, h.msgID(t, r0), "delivered", now, "evt-dup"))

	// Out of order: complaint arrives before delivery; complaint wins.
	assert.EqualValues(t, "applied", h.webhook(t, r1, h.msgID(t, r1), "complained", now, ""))
	assert.EqualValues(t, "ignored_lower_rank", h.webhook(t, r1, h.msgID(t, r1), "delivered", now.Add(-time.Minute), ""))

	// Bounce after delivered: bounce wins and suppresses the contact.
	h.webhook(t, r2, h.msgID(t, r2), "delivered", now, "")
	h.webhook(t, r2, h.msgID(t, r2), "bounced", now, "")
	assert.Equal(t, map[int64]string{c[0]: "delivered", c[1]: "complained", c[2]: "bounced"}, h.env.States(t, id))
	var suppressed int
	require.NoError(t, h.env.Admin.QueryRow(ctx, `SELECT count(*) FROM suppressions WHERE tenant_id = $1`, tenant).Scan(&suppressed))
	assert.Equal(t, 2, suppressed, "complaint and bounce both suppress")

	// Bad signature.
	_, err := h.wh.Handle(ctx, "123", "deadbeef", []byte(`{"event_id":"x"}`))
	assert.Error(t, err)

	// Event for a recipient we don't know: stored, no crash, 2xx.
	assert.EqualValues(t, "unknown_recipient", h.webhook(t, 987654321, "msg-unknown", "delivered", now, ""))
	h.env.AssertCountersExact(t, id)
}

// Webhook arrives while the worker is still waiting on the provider
// (timeout-after-accept). The webhook wins; the worker's write is ignored.
func TestWebhookBeforeSendRecorded(t *testing.T) {
	h := newHarness(t)
	tenant, c := h.env.Tenant(t, 1)
	id := h.create(t, tenant)
	rid := h.env.RecipientID(t, id, c[0])
	h.fp.Script(func(_, _ string, call int) testutil.Action {
		if call == 1 {
			return testutil.Block
		}
		return testutil.OK
	})
	done := make(chan struct{})
	go func() { defer close(done); h.sendAll(t, h.sender("w", 5*time.Second), id) }()
	testutil.Eventually(t, 2*time.Second, func() bool { return len(h.fp.Sent()) == 1 }, "accepted")
	msg := h.fp.Sent()[0].MessageID
	assert.EqualValues(t, "applied", h.webhook(t, rid, msg, "delivered", time.Now(), ""))
	h.fp.Release()
	<-done
	assert.Equal(t, "delivered", h.env.States(t, id)[c[0]])
	assert.Len(t, h.fp.Sent(), 1)
}

func TestProviderErrorsEventuallyFail(t *testing.T) {
	h := newHarness(t)
	tenant, c := h.env.Tenant(t, 1)
	id := h.create(t, tenant)
	h.fp.Script(func(_, _ string, _ int) testutil.Action { return testutil.ServerError })
	s := h.sender("w", 2*time.Second)
	s.Cfg.MaxClaims = 2
	// Claims are spaced by the release backoff; force expiry between passes.
	for i := 0; i < 3; i++ {
		h.sendAll(t, s, id)
		_, err := h.env.Admin.Exec(context.Background(), `UPDATE recipients SET lease_until = now() - interval '1 second' WHERE campaign_id = $1 AND state = 'sending'`, id)
		require.NoError(t, err)
	}
	assert.Equal(t, "failed", h.env.States(t, id)[c[0]])
	assert.Empty(t, h.fp.Sent(), "500 means nothing was sent")
}

func TestTenantIsolation(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	tenantA, contactsA := h.env.Tenant(t, 2)
	tenantB, _ := h.env.Tenant(t, 2)
	idA := h.create(t, tenantA)

	_, err := h.svc.Get(ctx, tenantB, idA)
	assert.ErrorIs(t, err, campaign.ErrNotFound)
	_, err = h.svc.Cancel(ctx, tenantB, idA)
	assert.ErrorIs(t, err, campaign.ErrNotFound)
	_, err = h.svc.Unsubscribe(ctx, tenantB, ref(contactsA[0]))
	assert.ErrorIs(t, err, campaign.ErrNotFound)
	_, _, err = h.svc.Create(ctx, campaign.CreateRequest{TenantID: tenantB, ContactListID: "all", Subject: "s", Body: "b"}, "")
	assert.NoError(t, err) // B's own list is fine...

	// Row-level security: even an unfiltered query as app_api sees only B.
	var visible int
	err = db.TenantTx(ctx, h.env.API, tenantB, func(tx pgxTx) error {
		return tx.QueryRow(ctx, `SELECT count(*) FROM campaigns WHERE id = $1`, idA).Scan(&visible)
	})
	require.NoError(t, err)
	assert.Zero(t, visible)

	// Without a tenant set, app_api sees nothing at all (fails closed).
	require.NoError(t, h.env.API.QueryRow(ctx, `SELECT count(*) FROM campaigns`).Scan(&visible))
	assert.Zero(t, visible)

	// Composite FK: a recipient cannot point at another tenant's contact.
	_, err = h.env.Admin.Exec(ctx, `INSERT INTO recipients (tenant_id, campaign_id, contact_id, chunk_no, state)
		SELECT $1, $2, $3, 99, 'queued'`, tenantB, idA, contactsA[1])
	assert.Error(t, err)
}

func TestStateMachineEnforcedByDatabase(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	tenant, c := h.env.Tenant(t, 1)
	id := h.create(t, tenant)
	rid := h.env.RecipientID(t, id, c[0])
	_, err := h.env.Admin.Exec(ctx, `UPDATE recipients SET state = 'bounced', provider_message_id = 'm' WHERE id = $1`, rid)
	require.NoError(t, err)
	_, err = h.env.Admin.Exec(ctx, `UPDATE recipients SET state = 'delivered' WHERE id = $1`, rid)
	assert.Error(t, err, "bounced -> delivered must be rejected by the database")
	_, err = h.env.Admin.Exec(ctx, `UPDATE recipients SET state = 'queued' WHERE id = $1`, rid)
	assert.Error(t, err)
	_, err = h.env.Admin.Exec(ctx, `UPDATE recipients SET state = 'sending' WHERE id = $1`, rid)
	assert.Error(t, err, "sending requires a lease")
}

// The expander crashes part-way, then two copies resume concurrently.
func TestExpanderResumesExactly(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	tenant, _ := h.env.Tenant(t, 1050)
	c, _, err := h.svc.Create(ctx, campaign.CreateRequest{TenantID: tenant, ContactListID: "all", Subject: "s", Body: "b"}, "")
	require.NoError(t, err)
	for i := 0; i < 3; i++ { // three chunks, then "crash"
		_, err := h.exp.Step(ctx, c.ID)
		require.NoError(t, err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); assert.NoError(t, h.exp.Run(ctx, c.ID)) }()
	}
	wg.Wait()
	got := h.env.AssertCountersExact(t, c.ID)
	assert.EqualValues(t, 1050, got["queued"])
	assert.Len(t, h.chunks(t, c.ID), 11)
}

// Relay dies after publishing but before marking the row: the message is
// published again, and the consumer is idempotent.
func TestOutboxRedeliveryIsHarmless(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	tenant, _ := h.env.Tenant(t, 250)
	c, _, err := h.svc.Create(ctx, campaign.CreateRequest{TenantID: tenant, ContactListID: "all", Subject: "s", Body: "b"}, "")
	require.NoError(t, err)

	pub := &recordingPublisher{}
	relay := &outbox.Relay{Pool: h.env.System, Pub: pub, Log: h.env.Log, BatchSize: 1000}
	crashCtx, crash := context.WithCancel(ctx)
	pub.onPublish = crash // "crash" right after publishing: commit fails
	_, _ = relay.RelayOnce(crashCtx)
	pub.onPublish = nil
	_, err = relay.RelayOnce(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, pub.count(c.ID), 2, "published twice")

	for i := 0; i < pub.count(c.ID); i++ { // consumer runs once per delivery
		require.NoError(t, h.exp.Run(ctx, c.ID))
	}
	assert.EqualValues(t, 250, h.env.AssertCountersExact(t, c.ID)["queued"])
}

type recordingPublisher struct {
	mu        sync.Mutex
	msgs      []string
	onPublish func()
}

func (p *recordingPublisher) Publish(_ context.Context, topic string, data []byte) error {
	p.mu.Lock()
	p.msgs = append(p.msgs, topic+string(data))
	p.mu.Unlock()
	if p.onPublish != nil {
		p.onPublish()
	}
	return nil
}

func (p *recordingPublisher) count(id string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, m := range p.msgs {
		if strings.HasPrefix(m, queue.TopicExpand) && strings.Contains(m, id) {
			n++
		}
	}
	return n
}

func testProviderReq(rid int64) providerclient.SendRequest {
	return providerclient.SendRequest{To: "x@example.test", Subject: "s", Body: "b", Metadata: map[string]string{"ref": ref(rid)}}
}

type pgxTx = pgx.Tx
