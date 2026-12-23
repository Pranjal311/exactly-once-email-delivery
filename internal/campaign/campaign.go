// Package campaign implements the tenant-facing operations: create (with
// Idempotency-Key), read status and counts, cancel, and unsubscribe.
package campaign

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"emailcamp/internal/db"
	"emailcamp/internal/outbox"
	"emailcamp/internal/queue"
)

// Errors mapped to HTTP status codes by the API layer.
var (
	ErrNotFound            = errors.New("not found")
	ErrListNotFound        = errors.New("contact list not found")
	ErrIdempotencyMismatch = errors.New("idempotency key reused with a different request body")
	ErrAlreadyCompleted    = errors.New("campaign already completed")
	ErrCancelPending       = errors.New("cancel accepted but in-flight sends have not drained yet; retry")
	ErrInvalid             = errors.New("invalid request")
)

// States reported by GET /campaigns/:id. "sending" is an in-flight email
// that has been handed to the provider but not yet confirmed; "complained"
// is reported separately from "delivered" (documented in README).
var States = []string{"queued", "sending", "sent", "delivered", "bounced", "complained", "failed", "suppressed", "cancelled"}

// Campaign is the API representation.
type Campaign struct {
	ID            string           `json:"id"`
	TenantID      string           `json:"tenantId"`
	ContactListID string           `json:"contactListId"`
	Subject       string           `json:"subject"`
	Body          string           `json:"body"`
	Status        string           `json:"status"`
	Expanded      bool             `json:"expanded"`
	CreatedAt     time.Time        `json:"createdAt"`
	CancelledAt   *time.Time       `json:"cancelledAt,omitempty"`
	CompletedAt   *time.Time       `json:"completedAt,omitempty"`
	Counts        map[string]int64 `json:"counts,omitempty"`
	Total         int64            `json:"total"`
}

// CreateRequest is the POST /campaigns body.
type CreateRequest struct {
	TenantID      string `json:"tenantId"`
	ContactListID string `json:"contactListId"`
	Subject       string `json:"subject"`
	Body          string `json:"body"`
}

// Hash is a stable fingerprint of the request, used to detect an
// Idempotency-Key reused with a different body.
func (r CreateRequest) Hash() string {
	b, _ := json.Marshal([]string{r.TenantID, r.ContactListID, r.Subject, r.Body})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// Service runs tenant-scoped operations. Pool must connect as app_api so
// row-level security applies.
type Service struct {
	Pool *pgxpool.Pool
	Log  *slog.Logger
	// CancelDrainTimeout bounds how long cancel waits for in-flight sends.
	// Must be >= the worker lease duration.
	CancelDrainTimeout time.Duration
}

var errRaced = errors.New("idempotency key raced")

// Create creates a campaign. With an idempotency key, a repeat of the same
// request returns the original campaign (replay=true) and a different body
// returns ErrIdempotencyMismatch. Concurrent duplicates are serialised by the
// (tenant_id, key) primary key: the loser blocks on the winner's insert, sees
// the conflict, and returns the winner's campaign.
func (s *Service) Create(ctx context.Context, req CreateRequest, idemKey string) (Campaign, bool, error) {
	if req.TenantID == "" || req.ContactListID == "" || req.Subject == "" || req.Body == "" {
		return Campaign{}, false, fmt.Errorf("%w: tenantId, contactListId, subject and body are required", ErrInvalid)
	}
	if len(idemKey) > 255 {
		return Campaign{}, false, fmt.Errorf("%w: Idempotency-Key longer than 255 characters", ErrInvalid)
	}
	hash := req.Hash()
	for attempt := 0; attempt < 3; attempt++ {
		var (
			out    Campaign
			replay bool
		)
		err := db.TenantTx(ctx, s.Pool, req.TenantID, func(tx pgx.Tx) error {
			if idemKey != "" {
				var storedHash, campaignID string
				err := tx.QueryRow(ctx, `SELECT request_hash, campaign_id::text FROM idempotency_keys
					WHERE tenant_id = $1 AND key = $2`, req.TenantID, idemKey).Scan(&storedHash, &campaignID)
				switch {
				case err == nil:
					if storedHash != hash {
						return ErrIdempotencyMismatch
					}
					c, err := getCampaign(ctx, tx, req.TenantID, campaignID)
					out, replay = c, true
					return err
				case !errors.Is(err, pgx.ErrNoRows):
					return fmt.Errorf("lookup idempotency key: %w", err)
				}
			}

			var listExists bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM contact_lists WHERE tenant_id = $1 AND id = $2)`,
				req.TenantID, req.ContactListID).Scan(&listExists); err != nil {
				return fmt.Errorf("check list: %w", err)
			}
			if !listExists {
				return ErrListNotFound
			}

			var id string
			if err := tx.QueryRow(ctx, `INSERT INTO campaigns (tenant_id, list_id, subject, body)
				VALUES ($1, $2, $3, $4) RETURNING id::text`,
				req.TenantID, req.ContactListID, req.Subject, req.Body).Scan(&id); err != nil {
				return fmt.Errorf("insert campaign: %w", err)
			}
			if idemKey != "" {
				tag, err := tx.Exec(ctx, `INSERT INTO idempotency_keys (tenant_id, key, request_hash, campaign_id)
					VALUES ($1, $2, $3, $4) ON CONFLICT (tenant_id, key) DO NOTHING`,
					req.TenantID, idemKey, hash, id)
				if err != nil {
					return fmt.Errorf("insert idempotency key: %w", err)
				}
				if tag.RowsAffected() == 0 {
					// A concurrent request with the same key committed first.
					// Roll back our campaign and re-read theirs.
					return errRaced
				}
			}
			if err := outbox.Enqueue(ctx, tx, queue.TopicExpand, queue.ExpandMsg{CampaignID: id}); err != nil {
				return err
			}
			c, err := getCampaign(ctx, tx, req.TenantID, id)
			out = c
			return err
		})
		if errors.Is(err, errRaced) {
			continue
		}
		if err != nil {
			return Campaign{}, false, err
		}
		if !replay {
			s.Log.Info("campaign created", "tenant_id", req.TenantID, "campaign_id", out.ID, "list_id", req.ContactListID)
		}
		return out, replay, nil
	}
	return Campaign{}, false, fmt.Errorf("idempotency key %q kept racing", idemKey)
}

func getCampaign(ctx context.Context, tx pgx.Tx, tenantID, id string) (Campaign, error) {
	var c Campaign
	var expandedAt *time.Time
	err := tx.QueryRow(ctx, `SELECT id::text, tenant_id, list_id, subject, body, status, expanded_at,
			created_at, cancelled_at, completed_at
		FROM campaigns WHERE tenant_id = $1 AND id = $2`, tenantID, id).
		Scan(&c.ID, &c.TenantID, &c.ContactListID, &c.Subject, &c.Body, &c.Status, &expandedAt,
			&c.CreatedAt, &c.CancelledAt, &c.CompletedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Campaign{}, ErrNotFound
	}
	if err != nil {
		return Campaign{}, fmt.Errorf("select campaign: %w", err)
	}
	c.Expanded = expandedAt != nil
	return c, nil
}

func validUUID(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i, ch := range id {
		switch i {
		case 8, 13, 18, 23:
			if ch != '-' {
				return false
			}
		default:
			if !(ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'f' || ch >= 'A' && ch <= 'F') {
				return false
			}
		}
	}
	return true
}

// Get returns the campaign with per-state counts. Counts are read from the
// sharded counter table (exact: maintained in the same transaction as every
// state change), so this is O(states x shards), not O(recipients).
func (s *Service) Get(ctx context.Context, tenantID, id string) (Campaign, error) {
	if !validUUID(id) {
		return Campaign{}, ErrNotFound
	}
	var out Campaign
	err := db.TenantTx(ctx, s.Pool, tenantID, func(tx pgx.Tx) error {
		c, err := getCampaign(ctx, tx, tenantID, id)
		if err != nil {
			return err
		}
		c.Counts = map[string]int64{}
		for _, st := range States {
			c.Counts[st] = 0
		}
		rows, err := tx.Query(ctx, `SELECT state, sum(n)::bigint FROM campaign_counters
			WHERE campaign_id = $1 GROUP BY state`, id)
		if err != nil {
			return fmt.Errorf("select counters: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var st string
			var n int64
			if err := rows.Scan(&st, &n); err != nil {
				return err
			}
			c.Counts[st] = n
			c.Total += n
		}
		out = c
		return rows.Err()
	})
	return out, err
}

// Cancel stops a campaign. Guarantee: once it returns nil (HTTP 200), no new
// email for this campaign is sent to the provider.
//
//  1. Flip status to 'cancelling' with an UPDATE on the campaign row. Workers
//     claim recipients only while holding FOR SHARE on that row and only if
//     status='active', so after this commits no new claim can happen.
//  2. Wait until every live lease ('sending' with lease_until in the future)
//     is gone. A worker never starts a provider call after its own lease
//     deadline, so after this point no in-flight send can still begin.
//  3. Flip status to 'cancelled'. Queued rows are moved to 'cancelled' by the
//     dispatcher in batches.
//
// Cancel is idempotent: calling it again on a cancelled campaign returns nil.
func (s *Service) Cancel(ctx context.Context, tenantID, id string) (Campaign, error) {
	if !validUUID(id) {
		return Campaign{}, ErrNotFound
	}
	err := db.TenantTx(ctx, s.Pool, tenantID, func(tx pgx.Tx) error {
		var st string
		err := tx.QueryRow(ctx, `SELECT status FROM campaigns WHERE tenant_id = $1 AND id = $2 FOR UPDATE`,
			tenantID, id).Scan(&st)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("lock campaign: %w", err)
		}
		switch st {
		case "completed":
			return ErrAlreadyCompleted
		case "active":
			_, err = tx.Exec(ctx, `UPDATE campaigns SET status = 'cancelling', updated_at = now() WHERE id = $1`, id)
			return err
		}
		return nil // cancelling or cancelled: continue / idempotent
	})
	if err != nil {
		return Campaign{}, err
	}

	deadline := time.Now().Add(s.CancelDrainTimeout)
	for {
		var live int64
		err := db.TenantTx(ctx, s.Pool, tenantID, func(tx pgx.Tx) error {
			return tx.QueryRow(ctx, `SELECT count(*) FROM recipients
				WHERE campaign_id = $1 AND state = 'sending' AND lease_until > now()`, id).Scan(&live)
		})
		if err != nil {
			return Campaign{}, fmt.Errorf("check in-flight: %w", err)
		}
		if live == 0 {
			break
		}
		if time.Now().After(deadline) {
			s.Log.Warn("cancel drain timed out", "tenant_id", tenantID, "campaign_id", id, "live_leases", live)
			return Campaign{}, ErrCancelPending
		}
		select {
		case <-ctx.Done():
			return Campaign{}, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}

	err = db.TenantTx(ctx, s.Pool, tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE campaigns SET status = 'cancelled', cancelled_at = now(), updated_at = now()
			WHERE id = $1 AND status = 'cancelling'`, id)
		return err
	})
	if err != nil {
		return Campaign{}, fmt.Errorf("mark cancelled: %w", err)
	}
	s.Log.Info("campaign cancelled", "tenant_id", tenantID, "campaign_id", id)
	return s.Get(ctx, tenantID, id)
}

// Unsubscribe suppresses a contact for all future sends of its tenant.
// Idempotent: a second call is a no-op. Recipients already claimed by a
// worker (in flight) may still be sent; every later claim skips the contact.
func (s *Service) Unsubscribe(ctx context.Context, tenantID, contactID string) (bool, error) {
	cid, err := strconv.ParseInt(contactID, 10, 64)
	if err != nil {
		return false, ErrNotFound
	}
	var created bool
	err = db.TenantTx(ctx, s.Pool, tenantID, func(tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM contacts WHERE tenant_id = $1 AND id = $2)`,
			tenantID, cid).Scan(&exists); err != nil {
			return fmt.Errorf("check contact: %w", err)
		}
		if !exists {
			return ErrNotFound
		}
		tag, err := tx.Exec(ctx, `INSERT INTO suppressions (tenant_id, contact_id, reason)
			VALUES ($1, $2, 'unsubscribed') ON CONFLICT (tenant_id, contact_id) DO NOTHING`, tenantID, cid)
		if err != nil {
			return fmt.Errorf("insert suppression: %w", err)
		}
		created = tag.RowsAffected() == 1
		return nil
	})
	if err == nil {
		s.Log.Info("contact unsubscribed", "tenant_id", tenantID, "contact_id", cid, "new", created)
	}
	return created, err
}
