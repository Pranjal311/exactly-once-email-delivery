// Command seed loads the exercise's seed data. Idempotent: each tenant is
// created in one transaction and skipped if it already exists, so re-running
// (or running it twice at once) never duplicates data.
//
//	tenant-a: 1,000,000 contacts, 1,000 suppressed; lists "all" and "chaos-100k"
//	tenant-b:    10,000 contacts,   100 suppressed; list "all"
//	tenant-c:        50 contacts,     5 suppressed; list "all"
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"emailcamp/internal/config"
	"emailcamp/internal/db"
	"emailcamp/internal/obs"
	"emailcamp/internal/runtime"
)

type tenantSeed struct {
	id, prefix string
	contacts   int
	suppressed int
	extraLists map[string]int // list id -> first N contacts
}

func main() {
	log := obs.NewLogger("seed")
	ctx, stop := runtime.SignalContext()
	defer stop()
	pool, err := db.Connect(ctx, config.MustString("SEED_DATABASE_URL"), 4, log)
	if err != nil {
		log.Error("connect", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	seeds := []tenantSeed{
		{id: "tenant-a", prefix: "a", contacts: 1_000_000, suppressed: 1_000, extraLists: map[string]int{"chaos-100k": 100_000}},
		{id: "tenant-b", prefix: "b", contacts: 10_000, suppressed: 100},
		{id: "tenant-c", prefix: "c", contacts: 50, suppressed: 5},
	}
	for _, s := range seeds {
		start := time.Now()
		created, err := seedTenant(ctx, pool, s)
		if err != nil {
			log.Error("seed failed", "tenant_id", s.id, "err", err)
			os.Exit(1)
		}
		log.Info("tenant seeded", "tenant_id", s.id, "created", created, "duration", time.Since(start).String())
	}
	log.Info("seed complete")
}

func seedTenant(ctx context.Context, pool *pgxpool.Pool, s tenantSeed) (bool, error) {
	created := false
	err := db.Tx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 7))`, s.id); err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM tenants WHERE id = $1)`, s.id).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return nil
		}
		steps := []struct {
			sql  string
			args []any
		}{
			{`INSERT INTO tenants (id, name) VALUES ($1, $1)`, []any{s.id}},
			{`INSERT INTO contacts (tenant_id, email)
			  SELECT $1, $2 || '-' || g || '@example.test' FROM generate_series(1, $3) g`, []any{s.id, s.prefix, s.contacts}},
			{`INSERT INTO contact_lists (tenant_id, id, name) VALUES ($1, 'all', 'All contacts')`, []any{s.id}},
			{`INSERT INTO contact_list_members (tenant_id, list_id, contact_id)
			  SELECT tenant_id, 'all', id FROM contacts WHERE tenant_id = $1`, []any{s.id}},
			// Spread suppressions evenly through the list.
			{`INSERT INTO suppressions (tenant_id, contact_id, reason)
			  SELECT tenant_id, id, 'imported' FROM (
			    SELECT tenant_id, id, row_number() OVER (ORDER BY id) AS rn FROM contacts WHERE tenant_id = $1) x
			  WHERE rn % ($2::bigint / $3::bigint) = 0 LIMIT $3::bigint`, []any{s.id, s.contacts, s.suppressed}},
		}
		for listID, n := range s.extraLists {
			steps = append(steps,
				struct {
					sql  string
					args []any
				}{`INSERT INTO contact_lists (tenant_id, id, name) VALUES ($1, $2, $2)`, []any{s.id, listID}},
				struct {
					sql  string
					args []any
				}{`INSERT INTO contact_list_members (tenant_id, list_id, contact_id)
				  SELECT tenant_id, $2, id FROM contacts WHERE tenant_id = $1 ORDER BY id LIMIT $3`, []any{s.id, listID, n}},
			)
		}
		for _, st := range steps {
			if _, err := tx.Exec(ctx, st.sql, st.args...); err != nil {
				return fmt.Errorf("%s: %w", st.sql[:40], err)
			}
		}
		created = true
		return nil
	})
	return created, err
}
