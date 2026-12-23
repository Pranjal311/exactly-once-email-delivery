// Package mockprovider is a stand-in for a third-party email provider
// (SendGrid/Mailgun-like). It is deliberately hostile: it fails requests,
// accepts emails and then never answers, adds latency, and delivers
// webhooks late, twice, out of order and with conflicting outcomes.
//
// It runs as several instances sharing ITS OWN Postgres (never the CRM's).
// Its sent_log is the ground truth for how many emails each contact got.
package mockprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"emailcamp/internal/db"
	"emailcamp/internal/providerclient"
)

// Faults is the current fault-injection setting.
type Faults struct {
	ErrorRate   float64 `json:"error_rate"`
	TimeoutRate float64 `json:"timeout_rate"`
	LatencyMS   int     `json:"latency_ms"`
}

// Config for the provider.
type Config struct {
	DedupeWindow    time.Duration // 10m per the exercise
	WebhookURL      string
	WebhookSecret   []byte
	WebhookMinDelay time.Duration // 1s
	WebhookMaxDelay time.Duration // 60s
	DuplicateRate   float64       // 0.10
	OutOfOrderRate  float64       // 0.10
	ConflictRate    float64       // share of bounces that also get a stale 'delivered'
	BounceRate      float64
	ComplaintRate   float64
}

// Provider is the HTTP service plus its webhook dispatcher.
type Provider struct {
	Pool *pgxpool.Pool
	Log  *slog.Logger
	Cfg  Config

	faults atomic.Pointer[Faults]
	http   *http.Client
}

// New builds a provider.
func New(pool *pgxpool.Pool, log *slog.Logger, cfg Config) *Provider {
	p := &Provider{Pool: pool, Log: log, Cfg: cfg, http: &http.Client{Timeout: 10 * time.Second}}
	p.faults.Store(&Faults{})
	return p
}

// InitFaults seeds the shared fault row from env values the first time only,
// so a restarted instance never undoes a change made via /admin/faults.
func (p *Provider) InitFaults(ctx context.Context, f Faults) error {
	_, err := p.Pool.Exec(ctx, `INSERT INTO faults (id, error_rate, timeout_rate, latency_ms) VALUES (1, $1, $2, $3)
		ON CONFLICT (id) DO NOTHING`, f.ErrorRate, f.TimeoutRate, f.LatencyMS)
	if err != nil {
		return err
	}
	return p.refreshFaults(ctx)
}

func (p *Provider) refreshFaults(ctx context.Context) error {
	var f Faults
	if err := p.Pool.QueryRow(ctx, `SELECT error_rate, timeout_rate, latency_ms FROM faults WHERE id = 1`).
		Scan(&f.ErrorRate, &f.TimeoutRate, &f.LatencyMS); err != nil {
		return err
	}
	p.faults.Store(&f)
	return nil
}

// RunFaultRefresher keeps every instance in sync with the shared setting.
func (p *Provider) RunFaultRefresher(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := p.refreshFaults(ctx); err != nil && ctx.Err() == nil {
				p.Log.Warn("fault refresh failed", "err", err)
			}
		}
	}
}

// Routes returns the HTTP handler.
func (p *Provider) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /send", p.send)
	mux.HandleFunc("GET /messages", p.messages)
	mux.HandleFunc("GET /admin/faults", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, p.faults.Load()) })
	mux.HandleFunc("POST /admin/faults", p.setFaults)
	mux.HandleFunc("GET /admin/sent-log", p.sentLog)
	mux.HandleFunc("GET /admin/webhooks", p.webhookLog)
	mux.HandleFunc("GET /admin/stats", p.stats)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

type event struct {
	id    string // duplicates share the id of the event they copy
	typ   string
	at    time.Time // event timestamp (when it "happened")
	due   time.Time // when we deliver it
	dup   bool
	stale bool
}

var outcomeRank = map[string]int{"delivered": 1, "bounced": 2, "complained": 3}

// plan decides the webhook events for one sent message.
func (p *Provider) plan(now time.Time) ([]event, string) {
	delay := func() time.Duration {
		span := p.Cfg.WebhookMaxDelay - p.Cfg.WebhookMinDelay
		if span <= 0 {
			return p.Cfg.WebhookMinDelay
		}
		return p.Cfg.WebhookMinDelay + time.Duration(rand.Int64N(int64(span)))
	}
	var evs []event
	roll := rand.Float64()
	switch {
	case roll < p.Cfg.ComplaintRate:
		d1 := delay()
		d2 := d1 + delay()/4 + time.Millisecond
		evs = append(evs, event{typ: "delivered", at: now.Add(d1), due: now.Add(d1)},
			event{typ: "complained", at: now.Add(d2), due: now.Add(d2)})
	case roll < p.Cfg.ComplaintRate+p.Cfg.BounceRate:
		d := delay()
		evs = append(evs, event{typ: "bounced", at: now.Add(d), due: now.Add(d)})
		if rand.Float64() < p.Cfg.ConflictRate {
			// Worked example "B": bounce first, then a late stale "delivered".
			evs = append(evs, event{typ: "delivered", at: now.Add(d / 2), due: now.Add(d + delay()/2), stale: true})
		}
	default:
		d := delay()
		evs = append(evs, event{typ: "delivered", at: now.Add(d), due: now.Add(d)})
	}
	final := "delivered"
	for _, e := range evs {
		if outcomeRank[e.typ] > outcomeRank[final] {
			final = e.typ
		}
	}
	for i := range evs {
		evs[i].id = "evt_" + uuid.NewString()
	}
	if rand.Float64() < p.Cfg.OutOfOrderRate {
		if len(evs) > 1 { // deliver the later event first
			evs[0].due, evs[len(evs)-1].due = evs[len(evs)-1].due, evs[0].due
		} else {
			evs[0].due = evs[0].due.Add(delay() / 2)
		}
	}
	n := len(evs)
	for i := 0; i < n; i++ {
		if rand.Float64() < p.Cfg.DuplicateRate {
			d := evs[i]
			d.dup = true
			d.due = d.due.Add(delay() / 4)
			evs = append(evs, d)
		}
	}
	return evs, final
}

func (p *Provider) send(w http.ResponseWriter, r *http.Request) {
	var req providerclient.SendRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil || req.To == "" {
		writeJSON(w, 400, map[string]string{"error": "body must include to, subject and body"})
		return
	}
	f := p.faults.Load()
	if f.LatencyMS > 0 {
		time.Sleep(time.Duration(f.LatencyMS) * time.Millisecond)
	}
	if rand.Float64() < f.ErrorRate {
		writeJSON(w, 500, map[string]string{"error": "simulated provider failure; nothing was sent"})
		return
	}

	key := r.Header.Get("Idempotency-Key")
	msgID, replayed, err := p.accept(r.Context(), key, req)
	if err != nil {
		p.Log.Error("send failed", "err", err)
		writeJSON(w, 500, map[string]string{"error": "internal error; nothing was sent"})
		return
	}
	if rand.Float64() < f.TimeoutRate {
		// Timeout after accept: the email is sent (committed above) but we
		// never answer. Hold the connection until the client gives up.
		<-r.Context().Done()
		return
	}
	writeJSON(w, 200, providerclient.SendResponse{MessageID: msgID, Replayed: replayed})
}

// accept records the email (or recognises a repeated key) atomically.
func (p *Provider) accept(ctx context.Context, key string, req providerclient.SendRequest) (string, bool, error) {
	msgID := "msg_" + uuid.NewString()
	var replayed bool
	err := db.RetryTx(ctx, p.Pool, func(tx pgx.Tx) error {
		replayed = false
		if key != "" {
			var got string
			err := tx.QueryRow(ctx, `
				INSERT INTO idempotency (key, message_id, first_seen) VALUES ($1, $2, clock_timestamp())
				ON CONFLICT (key) DO UPDATE SET message_id = EXCLUDED.message_id, first_seen = EXCLUDED.first_seen
				WHERE idempotency.first_seen < clock_timestamp() - make_interval(secs => $3)
				RETURNING message_id`, key, msgID, p.Cfg.DedupeWindow.Seconds()).Scan(&got)
			if errors.Is(err, pgx.ErrNoRows) {
				// Same key inside the window: no new email.
				if err := tx.QueryRow(ctx, `SELECT message_id FROM idempotency WHERE key = $1`, key).Scan(&msgID); err != nil {
					return err
				}
				replayed = true
				return nil
			}
			if err != nil {
				return err
			}
		}
		now := time.Now()
		evs, final := p.plan(now)
		if _, err := tx.Exec(ctx, `INSERT INTO sent_log (message_id, idempotency_key, ref, campaign_id, to_addr, subject, final_outcome)
			VALUES ($1, NULLIF($2, ''), $3, $4, $5, $6, $7)`,
			msgID, key, req.Metadata["ref"], req.Metadata["campaign_id"], req.To, req.Subject, final); err != nil {
			return err
		}
		for _, e := range evs {
			body, err := json.Marshal(providerclient.WebhookEvent{
				EventID: e.id, MessageID: msgID, Type: e.typ, Timestamp: e.at.UTC(), Metadata: req.Metadata,
			})
			if err != nil {
				return err
			}
			ts := now.Unix()
			sig := providerclient.Sign(p.Cfg.WebhookSecret, ts, body)
			if _, err := tx.Exec(ctx, `INSERT INTO webhook_queue (event_id, message_id, body, ts, signature, due_at, is_duplicate)
				VALUES ($1, $2, $3, $4, $5, $6, $7)`, e.id, msgID, body, ts, sig, e.due, e.dup); err != nil {
				return err
			}
		}
		return nil
	})
	return msgID, replayed, err
}

func (p *Provider) messages(w http.ResponseWriter, r *http.Request) {
	ref := r.URL.Query().Get("ref")
	if ref == "" {
		writeJSON(w, 400, map[string]string{"error": "ref is required"})
		return
	}
	rows, err := p.Pool.Query(r.Context(), `SELECT message_id, COALESCE(idempotency_key, ''), ref, sent_at
		FROM sent_log WHERE ref = $1 ORDER BY id`, ref)
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	defer rows.Close()
	out := []providerclient.Message{}
	for rows.Next() {
		var m providerclient.Message
		if err := rows.Scan(&m.MessageID, &m.IdempotencyKey, &m.Ref, &m.SentAt); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		out = append(out, m)
	}
	writeJSON(w, 200, out)
}

func (p *Provider) setFaults(w http.ResponseWriter, r *http.Request) {
	var f Faults
	if err := json.NewDecoder(r.Body).Decode(&f); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	if _, err := p.Pool.Exec(r.Context(), `UPDATE faults SET error_rate = $1, timeout_rate = $2, latency_ms = $3, updated_at = now() WHERE id = 1`,
		f.ErrorRate, f.TimeoutRate, f.LatencyMS); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	_ = p.refreshFaults(r.Context())
	p.Log.Info("faults updated", "error_rate", f.ErrorRate, "timeout_rate", f.TimeoutRate, "latency_ms", f.LatencyMS)
	writeJSON(w, 200, f)
}

// SentLogEntry is one row of the ground-truth log.
type SentLogEntry struct {
	MessageID      string    `json:"message_id"`
	IdempotencyKey string    `json:"idempotency_key"`
	Ref            string    `json:"ref"`
	CampaignID     string    `json:"campaign_id"`
	To             string    `json:"to"`
	FinalOutcome   string    `json:"final_outcome"`
	SentAt         time.Time `json:"sent_at"`
}

// sentLog streams the ground truth as NDJSON (optionally for one campaign).
func (p *Provider) sentLog(w http.ResponseWriter, r *http.Request) {
	q := `SELECT message_id, COALESCE(idempotency_key, ''), COALESCE(ref, ''), COALESCE(campaign_id, ''), to_addr, final_outcome, sent_at FROM sent_log`
	args := []any{}
	if c := r.URL.Query().Get("campaign_id"); c != "" {
		q += ` WHERE campaign_id = $1`
		args = append(args, c)
	}
	q += ` ORDER BY id`
	rows, err := p.Pool.Query(r.Context(), q, args...)
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	defer rows.Close()
	w.Header().Set("Content-Type", "application/x-ndjson")
	enc := json.NewEncoder(w)
	for rows.Next() {
		var e SentLogEntry
		if err := rows.Scan(&e.MessageID, &e.IdempotencyKey, &e.Ref, &e.CampaignID, &e.To, &e.FinalOutcome, &e.SentAt); err != nil {
			return
		}
		_ = enc.Encode(e)
	}
}

// WebhookLogEntry is a scheduled webhook, as signed, for replay.
type WebhookLogEntry struct {
	EventID   string `json:"event_id"`
	Body      string `json:"body"`
	Timestamp int64  `json:"ts"`
	Signature string `json:"signature"`
	Delivered bool   `json:"delivered"`
}

func (p *Provider) webhookLog(w http.ResponseWriter, r *http.Request) {
	q := `SELECT w.event_id, w.body, w.ts, w.signature, w.delivered_at IS NOT NULL FROM webhook_queue w`
	args := []any{}
	if c := r.URL.Query().Get("campaign_id"); c != "" {
		q += ` JOIN sent_log s ON s.message_id = w.message_id WHERE s.campaign_id = $1`
		args = append(args, c)
	}
	q += ` ORDER BY w.id`
	rows, err := p.Pool.Query(r.Context(), q, args...)
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	defer rows.Close()
	w.Header().Set("Content-Type", "application/x-ndjson")
	enc := json.NewEncoder(w)
	for rows.Next() {
		var e WebhookLogEntry
		var body []byte
		if err := rows.Scan(&e.EventID, &body, &e.Timestamp, &e.Signature, &e.Delivered); err != nil {
			return
		}
		e.Body = string(body)
		_ = enc.Encode(e)
	}
}

func (p *Provider) stats(w http.ResponseWriter, r *http.Request) {
	var sent, pending, delivered int64
	err := p.Pool.QueryRow(r.Context(), `SELECT (SELECT count(*) FROM sent_log),
		(SELECT count(*) FROM webhook_queue WHERE delivered_at IS NULL),
		(SELECT count(*) FROM webhook_queue WHERE delivered_at IS NOT NULL)`).Scan(&sent, &pending, &delivered)
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]int64{"sent": sent, "webhooks_pending": pending, "webhooks_delivered": delivered})
}

// RunWebhookDispatcher delivers due webhooks with retry and backoff. Rows
// are claimed with SKIP LOCKED so several provider instances share the
// work; a crash mid-batch rolls back and the events are sent again
// (duplicates, which the receiver must tolerate anyway).
func (p *Provider) RunWebhookDispatcher(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := p.dispatchOnce(ctx)
		if err != nil && ctx.Err() == nil {
			p.Log.Error("webhook dispatch failed", "err", err)
		}
		if n == 0 {
			select {
			case <-ctx.Done():
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
}

func (p *Provider) dispatchOnce(ctx context.Context) (int, error) {
	n := 0
	err := db.Tx(ctx, p.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT id, body, ts, signature, attempts FROM webhook_queue
			WHERE delivered_at IS NULL AND due_at <= now()
			ORDER BY due_at LIMIT 200 FOR UPDATE SKIP LOCKED`)
		if err != nil {
			return err
		}
		type item struct {
			id       int64
			body     []byte
			ts       int64
			sig      string
			attempts int
			status   int
		}
		var items []*item
		for rows.Next() {
			it := &item{}
			if err := rows.Scan(&it.id, &it.body, &it.ts, &it.sig, &it.attempts); err != nil {
				rows.Close()
				return err
			}
			items = append(items, it)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		var wg sync.WaitGroup
		for _, it := range items {
			wg.Add(1)
			go func(it *item) {
				defer wg.Done()
				it.status = p.post(ctx, it.body, it.ts, it.sig)
			}(it)
		}
		wg.Wait()
		for _, it := range items {
			if it.status >= 200 && it.status < 300 {
				_, err = tx.Exec(ctx, `UPDATE webhook_queue SET delivered_at = now(), attempts = attempts + 1, last_status = $2 WHERE id = $1`, it.id, it.status)
			} else {
				backoff := time.Duration(min(1<<min(it.attempts, 6), 60)) * time.Second
				_, err = tx.Exec(ctx, `UPDATE webhook_queue SET attempts = attempts + 1, last_status = $2,
					due_at = now() + make_interval(secs => $3) WHERE id = $1`, it.id, it.status, backoff.Seconds())
			}
			if err != nil {
				return err
			}
		}
		n = len(items)
		return nil
	})
	return n, err
}

func (p *Provider) post(ctx context.Context, body []byte, ts int64, sig string) int {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Cfg.WebhookURL, bytes.NewReader(body))
	if err != nil {
		return 0
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(providerclient.HeaderTimestamp, fmt.Sprint(ts))
	req.Header.Set(providerclient.HeaderSignature, sig)
	resp, err := p.http.Do(req)
	if err != nil {
		return 0
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}
