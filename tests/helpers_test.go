package tests

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"

	"emailcamp/internal/campaign"
	"emailcamp/internal/dispatcher"
	"emailcamp/internal/expand"
	"emailcamp/internal/providerclient"
	"emailcamp/internal/send"
	"emailcamp/internal/testutil"
	"emailcamp/internal/webhook"
)

const secret = "test-secret"

type harness struct {
	env *testutil.Env
	fp  *testutil.FakeProvider
	svc *campaign.Service
	exp *expand.Expander
	wh  *webhook.Handler
}

func newHarness(t *testing.T) *harness {
	env := testutil.DB(t)
	return &harness{
		env: env,
		fp:  testutil.NewFakeProvider(),
		svc: &campaign.Service{Pool: env.API, Log: env.Log, CancelDrainTimeout: 10 * time.Second},
		exp: &expand.Expander{Pool: env.System, Log: env.Log, ChunkSize: 100},
		wh:  &webhook.Handler{Pool: env.System, Log: env.Log, Secret: []byte(secret)},
	}
}

func (h *harness) sender(owner string, lease time.Duration) *send.Sender {
	return send.NewSender(h.env.System, h.fp, h.env.Log, send.Config{
		Owner: owner, Lease: lease, SafetyMargin: lease / 4, BatchSize: 50, Concurrency: 32,
		RequestTimeout: lease / 2, MaxClaims: 8,
	})
}

func (h *harness) dispatcher() *dispatcher.Dispatcher {
	return &dispatcher.Dispatcher{Pool: h.env.System, Provider: h.fp, Log: h.env.Log, Owner: "disp",
		Interval: time.Second, ChunkStale: time.Hour, ExpandStale: time.Hour, CancelTimeout: time.Minute}
}

// create makes a campaign over the tenant's "all" list and expands it.
func (h *harness) create(t *testing.T, tenant string) string {
	t.Helper()
	c, _, err := h.svc.Create(context.Background(), campaign.CreateRequest{
		TenantID: tenant, ContactListID: "all", Subject: "s", Body: "b"}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := h.exp.Run(context.Background(), c.ID); err != nil {
		t.Fatal(err)
	}
	return c.ID
}

func (h *harness) chunks(t *testing.T, campaignID string) []int {
	t.Helper()
	rows, err := h.env.Admin.Query(context.Background(), `SELECT chunk_no FROM campaign_chunks WHERE campaign_id = $1 ORDER BY 1`, campaignID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []int
	for rows.Next() {
		var c int
		_ = rows.Scan(&c)
		out = append(out, c)
	}
	return out
}

// sendAll runs one pass of the sender over every chunk.
func (h *harness) sendAll(t *testing.T, s *send.Sender, campaignID string) {
	t.Helper()
	for _, c := range h.chunks(t, campaignID) {
		if err := s.ProcessChunk(context.Background(), campaignID, c); err != nil {
			t.Fatal(err)
		}
	}
}

// webhook delivers a signed provider event.
func (h *harness) webhook(t *testing.T, recipientID int64, msgID, typ string, at time.Time, eventID string) webhook.Outcome {
	t.Helper()
	if eventID == "" {
		eventID = "evt-" + uuid.NewString()
	}
	body, _ := json.Marshal(providerclient.WebhookEvent{
		EventID: eventID, MessageID: msgID, Type: typ, Timestamp: at,
		Metadata: map[string]string{"ref": strconv.FormatInt(recipientID, 10)},
	})
	ts := time.Now().Unix()
	out, err := h.wh.Handle(context.Background(), strconv.FormatInt(ts, 10), providerclient.Sign([]byte(secret), ts, body), body)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func (h *harness) msgID(t *testing.T, recipientID int64) string {
	t.Helper()
	var m *string
	if err := h.env.Admin.QueryRow(context.Background(), `SELECT provider_message_id FROM recipients WHERE id = $1`, recipientID).Scan(&m); err != nil {
		t.Fatal(err)
	}
	if m == nil {
		t.Fatalf("recipient %d has no provider message id", recipientID)
	}
	return *m
}

func ref(id int64) string { return strconv.FormatInt(id, 10) }
