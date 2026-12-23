// Package dispatcher runs the periodic, cross-campaign maintenance loops:
//
//   - kick: re-publish work for chunks that have pending recipients but no
//     recent activity (lost Pub/Sub message, crashed worker, released leases)
//   - expand watchdog: re-publish expansion for campaigns whose expansion
//     stalled (expander crashed)
//   - complete: mark campaigns completed when every chunk is done
//   - cancel finaliser: move queued recipients of cancelled campaigns to
//     'cancelled' in batches, and resolve in-flight ones whose lease expired
//     by asking the provider whether they were sent
//
// Every loop is safe on N instances: rows are claimed with
// FOR UPDATE SKIP LOCKED or written with conditional UPDATEs, and all the
// work they publish is idempotent.
package dispatcher

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"emailcamp/internal/db"
	"emailcamp/internal/outbox"
	"emailcamp/internal/queue"
	"emailcamp/internal/send"
)

// Dispatcher holds the maintenance loops.
type Dispatcher struct {
	Pool     *pgxpool.Pool
	Provider send.Provider
	Log      *slog.Logger
	Owner    string

	Interval      time.Duration // loop period
	ChunkStale    time.Duration // re-kick a pending chunk after this long
	ExpandStale   time.Duration // re-kick a stalled expansion after this long
	CancelTimeout time.Duration // finish a 'cancelling' left behind by a crashed API
}

// Run loops until ctx ends.
func (d *Dispatcher) Run(ctx context.Context) {
	t := time.NewTicker(d.Interval)
	defer t.Stop()
	for {
		d.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Tick runs every loop once. Errors are logged; one failing loop must not
// stop the others.
func (d *Dispatcher) Tick(ctx context.Context) {
	for name, fn := range map[string]func(context.Context) error{
		"kick_chunks":     d.kickChunks,
		"kick_expansions": d.kickExpansions,
		"complete":        d.completeCampaigns,
		"stale_cancels":   d.finishStaleCancels,
		"cancel_finalise": d.finaliseCancelled,
	} {
		if err := fn(ctx); err != nil && ctx.Err() == nil {
			d.Log.Error("dispatcher loop failed", "loop", name, "err", err)
		}
	}
}

func (d *Dispatcher) kickChunks(ctx context.Context) error {
	return db.Tx(ctx, d.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			WITH stale AS (
				SELECT cc.campaign_id, cc.chunk_no
				FROM campaign_chunks cc
				JOIN campaigns c ON c.id = cc.campaign_id AND c.status = 'active'
				WHERE cc.done_at IS NULL
				  AND cc.kicked_at < now() - make_interval(secs => $1 * power(2, least(cc.kicks, 5)))
				ORDER BY cc.kicked_at
				LIMIT 500
				FOR UPDATE OF cc SKIP LOCKED
			)
			UPDATE campaign_chunks cc SET kicked_at = now(), kicks = cc.kicks + 1
			FROM stale WHERE cc.campaign_id = stale.campaign_id AND cc.chunk_no = stale.chunk_no
			RETURNING cc.campaign_id::text, cc.chunk_no`, d.ChunkStale.Seconds())
		if err != nil {
			return fmt.Errorf("select stale chunks: %w", err)
		}
		var msgs []queue.SendMsg
		for rows.Next() {
			var m queue.SendMsg
			if err := rows.Scan(&m.CampaignID, &m.Chunk); err != nil {
				rows.Close()
				return err
			}
			msgs = append(msgs, m)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, m := range msgs {
			if err := outbox.Enqueue(ctx, tx, queue.TopicSend, m); err != nil {
				return err
			}
		}
		if len(msgs) > 0 {
			d.Log.Info("re-kicked stale chunks", "count", len(msgs))
		}
		return nil
	})
}

func (d *Dispatcher) kickExpansions(ctx context.Context) error {
	return db.Tx(ctx, d.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			WITH stale AS (
				SELECT id FROM campaigns
				WHERE expanded_at IS NULL AND updated_at < now() - make_interval(secs => $1)
				LIMIT 100
				FOR UPDATE SKIP LOCKED
			)
			UPDATE campaigns c SET updated_at = now() FROM stale WHERE c.id = stale.id
			RETURNING c.id::text`, d.ExpandStale.Seconds())
		if err != nil {
			return fmt.Errorf("select stalled expansions: %w", err)
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, id := range ids {
			if err := outbox.Enqueue(ctx, tx, queue.TopicExpand, queue.ExpandMsg{CampaignID: id}); err != nil {
				return err
			}
			d.Log.Info("re-kicked stalled expansion", "campaign_id", id)
		}
		return nil
	})
}

func (d *Dispatcher) completeCampaigns(ctx context.Context) error {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE campaigns c SET status = 'completed', completed_at = now(), updated_at = now()
		WHERE c.status = 'active' AND c.expanded_at IS NOT NULL
		  AND NOT EXISTS (SELECT 1 FROM campaign_chunks cc WHERE cc.campaign_id = c.id AND cc.done_at IS NULL)`)
	if err != nil {
		return fmt.Errorf("complete campaigns: %w", err)
	}
	if tag.RowsAffected() > 0 {
		d.Log.Info("campaigns completed", "count", tag.RowsAffected())
	}
	return nil
}

// finishStaleCancels completes a cancel whose API call died after setting
// 'cancelling'. Same rule as the API: only once no live lease remains.
func (d *Dispatcher) finishStaleCancels(ctx context.Context) error {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE campaigns c SET status = 'cancelled', cancelled_at = now(), updated_at = now()
		WHERE c.status = 'cancelling' AND c.updated_at < now() - make_interval(secs => $1)
		  AND NOT EXISTS (SELECT 1 FROM recipients r
		                  WHERE r.campaign_id = c.id AND r.state = 'sending' AND r.lease_until > now())`,
		d.CancelTimeout.Seconds())
	if err != nil {
		return fmt.Errorf("finish stale cancels: %w", err)
	}
	if tag.RowsAffected() > 0 {
		d.Log.Warn("finished cancels abandoned by a crashed API instance", "count", tag.RowsAffected())
	}
	return nil
}

// finaliseCancelled drains cancelled campaigns in bounded batches.
func (d *Dispatcher) finaliseCancelled(ctx context.Context) error {
	rows, err := d.Pool.Query(ctx, `
		SELECT DISTINCT cc.campaign_id::text FROM campaign_chunks cc
		JOIN campaigns c ON c.id = cc.campaign_id AND c.status = 'cancelled'
		WHERE cc.done_at IS NULL LIMIT 20`)
	if err != nil {
		return fmt.Errorf("select cancelled campaigns: %w", err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, id := range ids {
		if err := d.finaliseOne(ctx, id); err != nil {
			d.Log.Error("cancel finalise failed", "campaign_id", id, "err", err)
		}
	}
	return nil
}

func (d *Dispatcher) finaliseOne(ctx context.Context, campaignID string) error {
	tag, err := d.Pool.Exec(ctx, `
		UPDATE recipients SET state = 'cancelled', updated_at = now()
		WHERE id IN (SELECT id FROM recipients WHERE campaign_id = $1 AND state = 'queued'
		             LIMIT 5000 FOR UPDATE SKIP LOCKED)`, campaignID)
	if err != nil {
		return fmt.Errorf("cancel queued: %w", err)
	}
	if tag.RowsAffected() > 0 {
		d.Log.Info("cancelled queued recipients", "campaign_id", campaignID, "count", tag.RowsAffected())
	}

	// In-flight recipients whose lease expired after the cancel: their last
	// attempt may or may not have reached the provider. We never send them
	// again; we ask the provider and record the truth.
	type lease struct {
		id, token int64
	}
	var leases []lease
	err = db.Tx(ctx, d.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			WITH cand AS (
				SELECT id FROM recipients
				WHERE campaign_id = $1 AND state = 'sending' AND lease_until < now()
				LIMIT 200 FOR UPDATE SKIP LOCKED
			)
			UPDATE recipients r SET lease_token = r.lease_token + 1, lease_owner = $2,
				lease_until = now() + interval '30 seconds', updated_at = now()
			FROM cand WHERE r.id = cand.id
			RETURNING r.id, r.lease_token`, campaignID, d.Owner)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var l lease
			if err := rows.Scan(&l.id, &l.token); err != nil {
				return err
			}
			leases = append(leases, l)
		}
		return rows.Err()
	})
	if err != nil {
		return fmt.Errorf("claim expired in-flight: %w", err)
	}
	for _, l := range leases {
		lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		msgs, err := d.Provider.LookupByRef(lctx, strconv.FormatInt(l.id, 10))
		cancel()
		if err != nil {
			d.Log.Warn("cancel reconcile lookup failed; will retry", "recipient_id", l.id, "err", err)
			continue // lease expires, next tick retries
		}
		state, msgID := "cancelled", (*string)(nil)
		if len(msgs) > 0 {
			state, msgID = "sent", &msgs[0].MessageID
		}
		if _, err := d.Pool.Exec(ctx, `UPDATE recipients SET state = $3,
				provider_message_id = COALESCE($4, provider_message_id),
				sent_at = CASE WHEN $3 = 'sent' THEN now() ELSE sent_at END,
				lease_until = NULL, lease_owner = NULL, updated_at = now()
			WHERE id = $1 AND lease_token = $2 AND state = 'sending'`, l.id, l.token, state, msgID); err != nil {
			d.Log.Error("cancel reconcile write failed", "recipient_id", l.id, "err", err)
		}
	}

	_, err = d.Pool.Exec(ctx, `
		UPDATE campaign_chunks cc SET done_at = now()
		WHERE cc.campaign_id = $1 AND cc.done_at IS NULL
		  AND NOT EXISTS (SELECT 1 FROM recipients r WHERE r.campaign_id = cc.campaign_id
		                  AND r.chunk_no = cc.chunk_no AND r.state IN ('queued', 'sending'))`, campaignID)
	if err != nil {
		return fmt.Errorf("close chunks: %w", err)
	}
	return nil
}
