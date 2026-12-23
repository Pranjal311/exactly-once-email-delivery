// Package expand turns a campaign's contact list into recipient rows,
// one chunk per transaction, without ever loading the audience into memory.
package expand

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"emailcamp/internal/db"
	"emailcamp/internal/outbox"
	"emailcamp/internal/queue"
)

// Expander creates recipients for a campaign.
type Expander struct {
	Pool      *pgxpool.Pool
	Log       *slog.Logger
	ChunkSize int
}

// Run expands the whole campaign, chunk by chunk. Safe to call concurrently
// and repeatedly for the same campaign (duplicate Pub/Sub deliveries): a
// per-campaign transaction-scoped advisory lock serialises expanders, and the
// cursor stored in the campaign row makes each chunk happen exactly once.
// If the process dies mid-way, the next delivery resumes from the cursor.
func (e *Expander) Run(ctx context.Context, campaignID string) error {
	for {
		done, err := e.Step(ctx, campaignID)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// Step expands one chunk. It returns done=true when the list is exhausted.
//
// In ONE transaction it: inserts up to ChunkSize recipients (keyset
// pagination on contact_id), marks already-suppressed contacts as
// 'suppressed', advances the cursor, registers the chunk and enqueues the
// send work in the outbox. Any crash rolls all of it back together.
func (e *Expander) Step(ctx context.Context, campaignID string) (bool, error) {
	var done bool
	err := db.RetryTx(ctx, e.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 42))`, campaignID); err != nil {
			return fmt.Errorf("advisory lock: %w", err)
		}
		var (
			tenantID, listID, status string
			cursor                   int64
			chunks                   int
			expanded                 bool
		)
		err := tx.QueryRow(ctx, `SELECT tenant_id, list_id, status, expand_cursor, expand_chunks, expanded_at IS NOT NULL
			FROM campaigns WHERE id = $1`, campaignID).
			Scan(&tenantID, &listID, &status, &cursor, &chunks, &expanded)
		if errors.Is(err, pgx.ErrNoRows) {
			e.Log.Error("expand: campaign does not exist; dropping message", "campaign_id", campaignID)
			done = true
			return nil
		}
		if err != nil {
			return fmt.Errorf("load campaign: %w", err)
		}
		if expanded {
			done = true
			return nil
		}

		// Cancelled-while-expanding campaigns still get their rows (as
		// 'cancelled') so final counts account for the whole list.
		cancelled := status != "active"
		var batchCount, queuedCount int64
		var maxContact *int64
		err = tx.QueryRow(ctx, `
			WITH batch AS (
				SELECT m.contact_id
				FROM contact_list_members m
				WHERE m.tenant_id = $1 AND m.list_id = $2 AND m.contact_id > $3
				ORDER BY m.contact_id
				LIMIT $4
			), ins AS (
				INSERT INTO recipients (tenant_id, campaign_id, contact_id, chunk_no, state)
				SELECT $1, $5, b.contact_id, $6,
				       CASE
				         WHEN $7 THEN 'cancelled'
				         WHEN EXISTS (SELECT 1 FROM suppressions s
				                      WHERE s.tenant_id = $1 AND s.contact_id = b.contact_id) THEN 'suppressed'
				         ELSE 'queued'
				       END
				FROM batch b
				ON CONFLICT (campaign_id, contact_id) DO NOTHING
				RETURNING state
			)
			SELECT (SELECT count(*) FROM batch),
			       (SELECT max(contact_id) FROM batch),
			       (SELECT count(*) FROM ins WHERE state = 'queued')`,
			tenantID, listID, cursor, e.ChunkSize, campaignID, chunks, cancelled).
			Scan(&batchCount, &maxContact, &queuedCount)
		if err != nil {
			return fmt.Errorf("insert chunk: %w", err)
		}

		if batchCount == 0 {
			if _, err := tx.Exec(ctx, `UPDATE campaigns SET expanded_at = now(), updated_at = now() WHERE id = $1`, campaignID); err != nil {
				return fmt.Errorf("mark expanded: %w", err)
			}
			e.Log.Info("campaign expanded", "campaign_id", campaignID, "tenant_id", tenantID, "chunks", chunks)
			done = true
			return nil
		}

		if _, err := tx.Exec(ctx, `UPDATE campaigns SET expand_cursor = $2, expand_chunks = $3, updated_at = now() WHERE id = $1`,
			campaignID, *maxContact, chunks+1); err != nil {
			return fmt.Errorf("advance cursor: %w", err)
		}
		if queuedCount > 0 {
			if _, err := tx.Exec(ctx, `INSERT INTO campaign_chunks (campaign_id, chunk_no) VALUES ($1, $2)
				ON CONFLICT DO NOTHING`, campaignID, chunks); err != nil {
				return fmt.Errorf("insert chunk row: %w", err)
			}
			if err := outbox.Enqueue(ctx, tx, queue.TopicSend, queue.SendMsg{CampaignID: campaignID, Chunk: chunks}); err != nil {
				return err
			}
		}
		e.Log.Debug("chunk expanded", "campaign_id", campaignID, "chunk", chunks, "rows", batchCount, "queued", queuedCount)
		return nil
	})
	return done, err
}
