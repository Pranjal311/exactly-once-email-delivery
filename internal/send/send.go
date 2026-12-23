// Package send claims recipients and hands them to the email provider.
//
// Correctness argument (details in DESIGN.md):
//
//   - Ownership: a recipient is claimed with FOR UPDATE SKIP LOCKED and a
//     lease (lease_owner, lease_until) plus a fencing token (lease_token,
//     incremented on every claim). Every write a worker makes afterwards is
//     conditional on "state='sending' AND lease_token=<mine>", so a worker that
//     lost its lease can no longer change the row.
//   - The provider is not fenced (it does not know our tokens), so we also
//     use time: a worker never STARTS a provider call after its own lease
//     deadline minus a safety margin, measured on its monotonic clock from a
//     point taken BEFORE the claim.
//   - The provider Idempotency-Key is derived from the recipient, not the
//     attempt: "r<recipient>-g<generation>". Any re-send inside the
//     provider's 10-minute dedupe window, by the same or another worker,
//     produces no second email.
//   - Outside the window (the "uncertain window"), we never re-send blindly:
//     we reconcile with the provider's message lookup first and only move to a
//     new generation (new key) when the provider says it has no such message.
package send

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"emailcamp/internal/db"
	"emailcamp/internal/providerclient"
)

// Provider is the part of the provider client the sender uses.
type Provider interface {
	Send(ctx context.Context, idempotencyKey string, req providerclient.SendRequest) (providerclient.SendResponse, error)
	LookupByRef(ctx context.Context, ref string) ([]providerclient.Message, error)
}

// Config tunes the sender. Zero values get defaults in NewSender.
type Config struct {
	Owner            string        // lease_owner written on claims
	Lease            time.Duration // claim lease length
	SafetyMargin     time.Duration // no provider call may start after lease-margin
	BatchSize        int           // recipients per claim
	Concurrency      int           // concurrent provider calls per worker process
	RequestTimeout   time.Duration // per provider HTTP call
	AttemptsPerClaim int           // provider attempts within one claim
	MaxClaims        int           // claims before a recipient is declared failed
	// DedupeSafeAge: a key first used longer ago than this may be outside the
	// provider's dedupe window (10m) and must not be blindly re-sent.
	DedupeSafeAge time.Duration
}

// Sender processes send work.
type Sender struct {
	Pool     *pgxpool.Pool
	Provider Provider
	Log      *slog.Logger
	Cfg      Config
	sem      chan struct{}
}

// NewSender fills defaults.
func NewSender(pool *pgxpool.Pool, p Provider, log *slog.Logger, cfg Config) *Sender {
	if cfg.Owner == "" {
		cfg.Owner = "worker"
	}
	if cfg.Lease == 0 {
		cfg.Lease = 30 * time.Second
	}
	if cfg.SafetyMargin == 0 {
		cfg.SafetyMargin = 5 * time.Second
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 100
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 128
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	if cfg.AttemptsPerClaim == 0 {
		cfg.AttemptsPerClaim = 4
	}
	if cfg.MaxClaims == 0 {
		cfg.MaxClaims = 8
	}
	if cfg.DedupeSafeAge == 0 {
		cfg.DedupeSafeAge = 9 * time.Minute
	}
	return &Sender{Pool: pool, Provider: p, Log: log, Cfg: cfg, sem: make(chan struct{}, cfg.Concurrency)}
}

type campaignInfo struct {
	tenantID, subject, body string
}

type claimed struct {
	id            int64
	contactID     int64
	email         string
	state         string // 'sending' or 'suppressed'
	oldState      string // 'queued', or 'sending' when reclaiming an expired lease
	token         int64
	generation    int
	claims        int
	outsideWindow bool // first attempt under this key is older than DedupeSafeAge
	suppressedNow bool // contact is suppressed (relevant for reclaims)
}

// ProcessChunk sends every claimable recipient of one chunk. Running it
// twice at the same time (duplicate delivery) is safe: SKIP LOCKED plus the
// state predicate give each recipient to exactly one claimer.
//
// Sends are pipelined: the next batch is claimed as soon as there is free
// concurrency, so one slow provider call (e.g. a timeout) only holds its own
// slot instead of stalling the whole batch. The semaphore bounds both
// in-flight calls and how far claiming can run ahead.
func (s *Sender) ProcessChunk(ctx context.Context, campaignID string, chunk int) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	for ctx.Err() == nil {
		claimStart := time.Now() // taken BEFORE the claim: conservative fence
		camp, batch, err := s.claim(ctx, campaignID, chunk)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			wg.Wait() // let in-flight sends settle before judging the chunk done
			return s.finishChunk(ctx, campaignID, chunk)
		}
		s.heartbeat(ctx, campaignID, chunk)
		deadline := claimStart.Add(s.Cfg.Lease - s.Cfg.SafetyMargin)
		for _, r := range batch {
			if r.state == "suppressed" {
				continue
			}
			wg.Add(1)
			s.sem <- struct{}{}
			go func(r claimed) {
				defer wg.Done()
				defer func() { <-s.sem }()
				s.handle(ctx, campaignID, camp, r, deadline)
			}(r)
		}
	}
	return ctx.Err()
}

// claim leases up to BatchSize recipients of the chunk.
func (s *Sender) claim(ctx context.Context, campaignID string, chunk int) (campaignInfo, []claimed, error) {
	var camp campaignInfo
	var out []claimed
	err := db.RetryTx(ctx, s.Pool, func(tx pgx.Tx) error {
		out = out[:0]
		var status string
		// FOR KEY SHARE: many claimers can hold it at once and it does not
		// block the expander's cursor UPDATE, but it DOES conflict with
		// cancel's SELECT ... FOR UPDATE. So claim and cancel are serialised:
		// either the claim commits first (cancel then waits for its lease to
		// drain) or cancel commits first (we see status != 'active' and claim
		// nothing).
		err := tx.QueryRow(ctx, `SELECT tenant_id, subject, body, status FROM campaigns WHERE id = $1 FOR KEY SHARE`,
			campaignID).Scan(&camp.tenantID, &camp.subject, &camp.body, &status)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("lock campaign: %w", err)
		}
		if status != "active" {
			return nil
		}
		rows, err := tx.Query(ctx, `
			WITH cand AS (
				SELECT r.id, r.tenant_id, r.contact_id, r.state AS old_state
				FROM recipients r
				WHERE r.campaign_id = $1 AND r.chunk_no = $2
				  AND (r.state = 'queued' OR (r.state = 'sending' AND r.lease_until < now()))
				ORDER BY r.id
				LIMIT $3
				FOR UPDATE SKIP LOCKED
			)
			UPDATE recipients r SET
				state = CASE WHEN cand.old_state = 'queued' AND s.contact_id IS NOT NULL
				             THEN 'suppressed' ELSE 'sending' END,
				lease_token      = r.lease_token + 1,
				lease_owner      = $4,
				lease_until      = now() + make_interval(secs => $5),
				claims           = r.claims + 1,
				first_attempt_at = CASE WHEN cand.old_state = 'queued' AND s.contact_id IS NOT NULL
				                        THEN r.first_attempt_at ELSE COALESCE(r.first_attempt_at, now()) END,
				updated_at       = now()
			FROM cand
			JOIN contacts c ON c.tenant_id = cand.tenant_id AND c.id = cand.contact_id
			LEFT JOIN suppressions s ON s.tenant_id = cand.tenant_id AND s.contact_id = cand.contact_id
			WHERE r.id = cand.id
			RETURNING r.id, r.contact_id, c.email, r.state, cand.old_state, r.lease_token,
			          r.idem_generation, r.claims,
			          COALESCE(r.first_attempt_at < now() - make_interval(secs => $6), false),
			          s.contact_id IS NOT NULL`,
			campaignID, chunk, s.Cfg.BatchSize, s.Cfg.Owner, s.Cfg.Lease.Seconds(), s.Cfg.DedupeSafeAge.Seconds())
		if err != nil {
			return fmt.Errorf("claim: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var c claimed
			if err := rows.Scan(&c.id, &c.contactID, &c.email, &c.state, &c.oldState, &c.token,
				&c.generation, &c.claims, &c.outsideWindow, &c.suppressedNow); err != nil {
				return err
			}
			out = append(out, c)
		}
		return rows.Err()
	})
	return camp, out, err
}

// heartbeat tells the reaper this chunk is being worked on, so it is not
// re-published while a worker is busy with it. Best effort: losing a
// heartbeat only costs a redundant (harmless) re-kick.
func (s *Sender) heartbeat(ctx context.Context, campaignID string, chunk int) {
	if _, err := s.Pool.Exec(ctx, `UPDATE campaign_chunks SET kicked_at = now(), kicks = 0
		WHERE campaign_id = $1 AND chunk_no = $2 AND done_at IS NULL`, campaignID, chunk); err != nil {
		s.Log.Warn("chunk heartbeat failed", "campaign_id", campaignID, "chunk", chunk, "err", err)
	}
}

// finishChunk marks the chunk done when nothing in it is queued or in flight.
func (s *Sender) finishChunk(ctx context.Context, campaignID string, chunk int) error {
	_, err := s.Pool.Exec(ctx, `
		UPDATE campaign_chunks SET done_at = now()
		WHERE campaign_id = $1 AND chunk_no = $2 AND done_at IS NULL
		  AND NOT EXISTS (SELECT 1 FROM recipients
		                  WHERE campaign_id = $1 AND chunk_no = $2 AND state IN ('queued', 'sending'))`,
		campaignID, chunk)
	if err != nil {
		return fmt.Errorf("finish chunk: %w", err)
	}
	return nil
}

// IdempotencyKey is the provider key for a recipient generation.
func IdempotencyKey(id int64, gen int) string {
	return "r" + strconv.FormatInt(id, 10) + "-g" + strconv.Itoa(gen)
}

// handle drives one claimed recipient to a final state, or releases it.
func (s *Sender) handle(ctx context.Context, campaignID string, camp campaignInfo, r claimed, deadline time.Time) {
	log := s.Log.With("tenant_id", camp.tenantID, "campaign_id", campaignID, "recipient_id", r.id, "lease_token", r.token)
	reclaim := r.oldState == "sending"

	// A reclaim whose earlier attempt may have reached the provider, in a
	// situation where re-sending under the same key is NOT safe (outside the
	// dedupe window) or NOT wanted (contact unsubscribed meanwhile, or we are
	// about to give up): ask the provider what really happened.
	if reclaim && (r.outsideWindow || r.suppressedNow || r.claims > s.Cfg.MaxClaims) {
		found, msgID, err := s.lookup(ctx, deadline, r.id)
		if err != nil {
			log.Warn("reconcile lookup failed; releasing for retry", "err", err)
			s.release(ctx, log, r, "reconcile: "+err.Error())
			return
		}
		if found {
			log.Info("reconcile: provider already sent this email; adopting it", "provider_message_id", msgID)
			s.finish(ctx, log, r, "sent", msgID, "")
			return
		}
		switch {
		case r.suppressedNow:
			log.Info("reconcile: never sent and contact is now suppressed")
			s.finish(ctx, log, r, "suppressed", "", "")
			return
		case r.claims > s.Cfg.MaxClaims:
			log.Error("giving up: provider never accepted this email", "claims", r.claims)
			s.finish(ctx, log, r, "failed", "", "exhausted retries")
			return
		default: // outside window and provably not sent: new generation, new key
			if !s.bumpGeneration(ctx, log, &r) {
				return
			}
			log.Warn("reconcile: earlier attempt never reached the provider; re-sending under a new idempotency key",
				"generation", r.generation)
		}
	}

	key := IdempotencyKey(r.id, r.generation)
	req := providerclient.SendRequest{
		To: r.email, Subject: camp.subject, Body: camp.body,
		Metadata: map[string]string{"ref": strconv.FormatInt(r.id, 10), "campaign_id": campaignID, "tenant_id": camp.tenantID},
	}
	uncertain := reclaim // an earlier claim's attempt may have been accepted
	var lastErr error
	for attempt := 0; attempt < s.Cfg.AttemptsPerClaim; attempt++ {
		remaining := time.Until(deadline)
		if remaining < 200*time.Millisecond {
			break // fence: never start a call this close to losing the lease
		}
		// The local fence above uses this process's monotonic clock, which
		// stops while a VM is suspended. Confirm the lease against the
		// database clock right before the call, so a worker that was frozen
		// past its lease never calls the provider again.
		if !s.leaseValid(ctx, log, r) {
			return
		}
		cctx, cancel := context.WithTimeout(ctx, min(s.Cfg.RequestTimeout, remaining))
		resp, err := s.Provider.Send(cctx, key, req)
		cancel()
		if err == nil {
			s.finish(ctx, log, r, "sent", resp.MessageID, "")
			return
		}
		lastErr = err
		if ctx.Err() != nil {
			break
		}
		if providerclient.IsPermanent(err) {
			// The provider refused the request outright (4xx): nothing was
			// sent and retrying cannot help.
			log.Error("provider rejected email permanently", "err", err)
			s.finish(ctx, log, r, "failed", "", err.Error())
			return
		}
		if providerclient.IsUncertain(err) {
			uncertain = true
			log.Warn("provider call outcome unknown; retrying with same idempotency key", "attempt", attempt, "err", err)
			continue
		}
		// 5xx: the provider says nothing was sent. Back off and retry.
		backoff := time.Duration(25<<attempt)*time.Millisecond + time.Duration(rand.IntN(25))*time.Millisecond
		log.Debug("provider 5xx; backing off", "attempt", attempt, "backoff", backoff, "err", err)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
		}
	}

	if !uncertain && r.claims >= s.Cfg.MaxClaims {
		log.Error("email failed: provider kept returning errors", "claims", r.claims, "err", lastErr)
		s.finish(ctx, log, r, "failed", "", errString(lastErr))
		return
	}
	// Not resolved in this claim: leave it 'sending' and let the lease run
	// out (with backoff) so it is reclaimed later under the SAME key.
	s.release(ctx, log, r, errString(lastErr))
}

func errString(err error) string {
	if err == nil {
		return "lease deadline reached"
	}
	return err.Error()
}

func (s *Sender) lookup(ctx context.Context, deadline time.Time, id int64) (bool, string, error) {
	remaining := time.Until(deadline)
	if remaining < 200*time.Millisecond {
		return false, "", errors.New("lease deadline reached before lookup")
	}
	cctx, cancel := context.WithTimeout(ctx, min(s.Cfg.RequestTimeout, remaining))
	defer cancel()
	msgs, err := s.Provider.LookupByRef(cctx, strconv.FormatInt(id, 10))
	if err != nil {
		return false, "", err
	}
	if len(msgs) == 0 {
		return false, "", nil
	}
	return true, msgs[0].MessageID, nil
}

// finish moves a claimed recipient to a final state, fenced by lease_token.
// Zero rows updated means we lost the lease (someone else owns it now) or a
// webhook already advanced the row: either way our write must not apply.
func (s *Sender) finish(ctx context.Context, log *slog.Logger, r claimed, state, msgID, lastErr string) {
	wctx := context.WithoutCancel(ctx) // do not lose a known result on shutdown
	var msg, errText *string
	if msgID != "" {
		msg = &msgID
	}
	if lastErr != "" {
		errText = &lastErr
	}
	tag, err := s.Pool.Exec(wctx, `
		UPDATE recipients SET
			state = $3,
			provider_message_id = COALESCE($4, provider_message_id),
			sent_at = CASE WHEN $3 = 'sent' THEN now() ELSE sent_at END,
			last_error = $5,
			lease_until = NULL, lease_owner = NULL,
			updated_at = now()
		WHERE id = $1 AND lease_token = $2 AND state = 'sending'`,
		r.id, r.token, state, msg, errText)
	if err != nil {
		// The outcome is known but not recorded. The lease will expire and the
		// reclaim resolves it (same key inside the window / reconcile outside).
		log.Error("failed to record send result", "state", state, "provider_message_id", msgID, "err", err)
		return
	}
	if tag.RowsAffected() == 0 {
		log.Info("result not recorded: lease lost or webhook already advanced the recipient", "state", state)
	}
}

// release ends this claim without a result. lease_until is pushed out by a
// backoff so the recipient is retried later, by any worker, with the same key.
func (s *Sender) release(ctx context.Context, log *slog.Logger, r claimed, reason string) {
	backoff := time.Duration(min(1<<min(r.claims, 5), 20)) * time.Second
	_, err := s.Pool.Exec(context.WithoutCancel(ctx), `
		UPDATE recipients SET lease_until = now() + make_interval(secs => $3), last_error = $4, updated_at = now()
		WHERE id = $1 AND lease_token = $2 AND state = 'sending'`,
		r.id, r.token, backoff.Seconds(), reason)
	if err != nil {
		log.Error("failed to release recipient (lease will expire on its own)", "err", err)
	}
}

// leaseValid reports whether this worker still owns r with at least
// SafetyMargin left, measured on the database clock (the clock that set the
// lease and that every other worker's claim uses). It is false when the lease
// was lost, and also when the check itself fails: no proof, no call.
func (s *Sender) leaseValid(ctx context.Context, log *slog.Logger, r claimed) bool {
	var ok bool
	err := s.Pool.QueryRow(ctx, `
		SELECT lease_until > now() + make_interval(secs => $3)
		FROM recipients WHERE id = $1 AND lease_token = $2 AND state = 'sending'`,
		r.id, r.token, s.Cfg.SafetyMargin.Seconds()).Scan(&ok)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		log.Warn("lease lost (re-claimed or finished elsewhere); not calling provider")
		return false
	case err != nil:
		log.Warn("lease check failed; not calling provider", "err", err)
		return false
	case !ok:
		log.Warn("lease expired by database clock (process or VM was paused); not calling provider")
		return false
	}
	return true
}

// bumpGeneration starts a new idempotency generation after reconciliation
// proved the old key never produced an email.
func (s *Sender) bumpGeneration(ctx context.Context, log *slog.Logger, r *claimed) bool {
	var gen int
	err := s.Pool.QueryRow(ctx, `
		UPDATE recipients SET idem_generation = idem_generation + 1, first_attempt_at = now(), updated_at = now()
		WHERE id = $1 AND lease_token = $2 AND state = 'sending'
		RETURNING idem_generation`, r.id, r.token).Scan(&gen)
	if errors.Is(err, pgx.ErrNoRows) {
		log.Info("lease lost before generation bump")
		return false
	}
	if err != nil {
		log.Error("generation bump failed", "err", err)
		return false
	}
	r.generation = gen
	return true
}
