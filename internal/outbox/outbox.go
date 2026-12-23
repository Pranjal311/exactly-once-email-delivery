// Package outbox implements the transactional outbox. A state change and the
// work it triggers are written in ONE database transaction (Enqueue); the
// Relay later publishes the work to Pub/Sub. So it is impossible to commit
// the change and lose the work, or to publish work for a change that rolled
// back. The relay is at-least-once; consumers are idempotent.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"emailcamp/internal/db"
)

// Publisher is the subset of the queue the relay needs.
type Publisher interface {
	Publish(ctx context.Context, topic string, data []byte) error
}

// Enqueue records a message inside the caller's transaction.
func Enqueue(ctx context.Context, tx pgx.Tx, topic string, msg any) error {
	b, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal outbox payload: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO outbox (topic, payload) VALUES ($1, $2)`, topic, b); err != nil {
		return fmt.Errorf("insert outbox: %w", err)
	}
	return nil
}

// Relay moves outbox rows to Pub/Sub. Any number of relays may run: each
// batch is claimed with FOR UPDATE SKIP LOCKED, so two relays never publish
// the same row concurrently. If a relay is killed after publishing but before
// committing, the row is published again later: a duplicate, which consumers
// tolerate by design.
type Relay struct {
	Pool      *pgxpool.Pool
	Pub       Publisher
	Log       *slog.Logger
	BatchSize int
	Interval  time.Duration
}

// Run loops until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) {
	lastCleanup := time.Now()
	for ctx.Err() == nil {
		n, err := r.RelayOnce(ctx)
		if err != nil && ctx.Err() == nil {
			r.Log.Error("outbox relay failed", "err", err)
		}
		if time.Since(lastCleanup) > time.Minute {
			r.cleanup(ctx)
			lastCleanup = time.Now()
		}
		if n == 0 || err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(r.Interval):
			}
		}
	}
}

// RelayOnce publishes one batch and returns how many rows it published.
func (r *Relay) RelayOnce(ctx context.Context) (int, error) {
	published := 0
	err := db.Tx(ctx, r.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, topic, payload FROM outbox
			WHERE published_at IS NULL
			ORDER BY id
			LIMIT $1
			FOR UPDATE SKIP LOCKED`, r.BatchSize)
		if err != nil {
			return fmt.Errorf("select outbox: %w", err)
		}
		type item struct {
			id      int64
			topic   string
			payload []byte
		}
		var items []item
		for rows.Next() {
			var it item
			if err := rows.Scan(&it.id, &it.topic, &it.payload); err != nil {
				rows.Close()
				return err
			}
			items = append(items, it)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(items) == 0 {
			return nil
		}

		var (
			mu   sync.Mutex
			done []int64
			wg   sync.WaitGroup
		)
		for _, it := range items {
			wg.Add(1)
			go func(it item) {
				defer wg.Done()
				pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				if err := r.Pub.Publish(pctx, it.topic, it.payload); err != nil {
					r.Log.Warn("publish failed; will retry", "outbox_id", it.id, "topic", it.topic, "err", err)
					return
				}
				mu.Lock()
				done = append(done, it.id)
				mu.Unlock()
			}(it)
		}
		wg.Wait()
		if len(done) > 0 {
			if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, done); err != nil {
				return fmt.Errorf("mark published: %w", err)
			}
		}
		published = len(done)
		return nil
	})
	return published, err
}

func (r *Relay) cleanup(ctx context.Context) {
	tag, err := r.Pool.Exec(ctx, `
		DELETE FROM outbox WHERE id IN (
			SELECT id FROM outbox WHERE published_at < now() - interval '1 hour' LIMIT 10000)`)
	if err != nil {
		r.Log.Warn("outbox cleanup failed", "err", err)
		return
	}
	if tag.RowsAffected() > 0 {
		r.Log.Info("outbox cleaned", "rows", tag.RowsAffected())
	}
}
