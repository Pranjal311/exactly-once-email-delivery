// Package webhook ingests provider delivery events.
//
// Rules (DESIGN.md "Webhook handling"):
//   - Authenticity: HMAC-SHA256 over "timestamp.body" with a shared secret.
//   - Duplicates: provider_events.event_id is the primary key; a repeated
//     event inserts nothing and changes nothing.
//   - Ordering: a recipient only moves UP the rank
//     sending < failed < sent < delivered < bounced < complained.
//     So "bounced then a late delivered" stays bounced, and "delivered then
//     complained" ends complained, whatever order they arrive in.
//   - Bounce/complaint suppress the contact for the tenant, in the same
//     transaction as the state change.
//   - The handler returns 2xx only after commit, so the provider retries
//     anything we failed to persist.
package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"emailcamp/internal/db"
	"emailcamp/internal/providerclient"
)

// Errors mapped to HTTP codes.
var (
	ErrBadSignature = errors.New("invalid webhook signature")
	ErrBadPayload   = errors.New("invalid webhook payload")
)

var rank = map[string]int{
	"queued": 0, "sending": 1, "failed": 2, "sent": 3,
	"delivered": 4, "bounced": 5, "complained": 6,
	"suppressed": -1, "cancelled": -1,
}

// Handler applies webhook events. Pool must be the system (cross-tenant)
// pool: the event identifies the recipient, the recipient identifies the
// tenant. Signature verification is what makes that trustworthy.
type Handler struct {
	Pool   *pgxpool.Pool
	Log    *slog.Logger
	Secret []byte
}

// Outcome describes what an event did (stored and returned for debugging).
type Outcome string

// Handle verifies, deduplicates and applies one event.
func (h *Handler) Handle(ctx context.Context, timestamp, signature string, body []byte) (Outcome, error) {
	if !providerclient.Verify(h.Secret, timestamp, signature, body) {
		return "", ErrBadSignature
	}
	var ev providerclient.WebhookEvent
	if err := json.Unmarshal(body, &ev); err != nil {
		return "", fmt.Errorf("%w: %v", ErrBadPayload, err)
	}
	if ev.EventID == "" || ev.MessageID == "" || ev.Timestamp.IsZero() {
		return "", fmt.Errorf("%w: event_id, message_id and timestamp are required", ErrBadPayload)
	}
	if _, ok := rank[ev.Type]; !ok || rank[ev.Type] < 4 {
		return "", fmt.Errorf("%w: unknown event type %q", ErrBadPayload, ev.Type)
	}
	var recipientID *int64
	if ref, ok := ev.Metadata["ref"]; ok {
		if id, err := strconv.ParseInt(ref, 10, 64); err == nil {
			recipientID = &id
		}
	}

	var outcome Outcome
	err := db.RetryTx(ctx, h.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO provider_events
				(event_id, provider_message_id, recipient_id, event_type, occurred_at, outcome)
			VALUES ($1, $2, $3, $4, $5, 'pending')
			ON CONFLICT (event_id) DO NOTHING`,
			ev.EventID, ev.MessageID, recipientID, ev.Type, ev.Timestamp)
		if err != nil {
			return fmt.Errorf("insert event: %w", err)
		}
		if tag.RowsAffected() == 0 {
			outcome = "duplicate"
			return nil
		}

		// Resolve the recipient: by our ref, else by provider message id.
		var (
			id              int64
			tenantID, state string
			contactID       int64
		)
		q := `SELECT id, tenant_id, contact_id, state FROM recipients WHERE id = $1 FOR UPDATE`
		arg := any(recipientID)
		if recipientID == nil {
			q = `SELECT id, tenant_id, contact_id, state FROM recipients WHERE provider_message_id = $1 FOR UPDATE`
			arg = ev.MessageID
		}
		err = tx.QueryRow(ctx, q, arg).Scan(&id, &tenantID, &contactID, &state)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			outcome = "unknown_recipient"
		case err != nil:
			return fmt.Errorf("load recipient: %w", err)
		case rank[state] < 0:
			// Suppressed/cancelled recipients were never handed to the
			// provider, so an event for one means our records disagree with
			// the provider. Keep the event and shout; do not rewrite history.
			outcome = "ignored_never_sent"
			h.Log.Error("webhook for a recipient we never sent", "recipient_id", id, "state", state,
				"event_type", ev.Type, "event_id", ev.EventID)
		case rank[ev.Type] <= rank[state]:
			outcome = "ignored_lower_rank" // e.g. late 'delivered' after 'bounced'
		default:
			if _, err := tx.Exec(ctx, `UPDATE recipients SET
					state = $2,
					provider_message_id = COALESCE(provider_message_id, $3),
					sent_at = COALESCE(sent_at, $4),
					lease_until = NULL, lease_owner = NULL,
					updated_at = now()
				WHERE id = $1`, id, ev.Type, ev.MessageID, ev.Timestamp); err != nil {
				return fmt.Errorf("apply event: %w", err)
			}
			outcome = "applied"
		}

		if outcome != "unknown_recipient" && (ev.Type == "bounced" || ev.Type == "complained") {
			if _, err := tx.Exec(ctx, `INSERT INTO suppressions (tenant_id, contact_id, reason)
				VALUES ($1, $2, $3) ON CONFLICT (tenant_id, contact_id) DO NOTHING`,
				tenantID, contactID, ev.Type); err != nil {
				return fmt.Errorf("suppress contact: %w", err)
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE provider_events SET outcome = $2 WHERE event_id = $1`, ev.EventID, string(outcome)); err != nil {
			return fmt.Errorf("record outcome: %w", err)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if outcome == "unknown_recipient" {
		h.Log.Warn("webhook for unknown recipient", "event_id", ev.EventID, "message_id", ev.MessageID)
	}
	return outcome, nil
}
