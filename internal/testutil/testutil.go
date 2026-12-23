// Package testutil provides a real Postgres (testcontainers) with the
// application schema, plus an in-memory fake provider with a ground-truth
// log, for the failure tests.
package testutil

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpg "github.com/testcontainers/testcontainers-go/modules/postgres"

	"emailcamp/internal/db"
	"emailcamp/migrations"
)

// Env is a migrated database with the three pools the app uses.
type Env struct {
	Admin  *pgxpool.Pool // superuser: test setup and assertions
	API    *pgxpool.Pool // app_api: row-level security enforced
	System *pgxpool.Pool // app_system: workers, dispatcher, webhooks
	Log    *slog.Logger
}

var (
	once    sync.Once
	shared  *Env
	initErr error
)

// Log is a quiet logger for tests (set TEST_LOG=1 to see app logs).
func Log() *slog.Logger {
	level := slog.LevelError + 1
	if os.Getenv("TEST_LOG") != "" {
		level = slog.LevelDebug
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
}

// DB returns the shared, migrated test database. Tests isolate themselves by
// creating their own tenants (random ids), which is also what the system
// does in production.
func DB(t testing.TB) *Env {
	t.Helper()
	once.Do(func() { shared, initErr = start() })
	if initErr != nil {
		t.Fatalf("test database: %v", initErr)
	}
	return shared
}

func start() (*Env, error) {
	ctx := context.Background()
	log := Log()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		c, err := tcpg.Run(ctx, "postgres:16-alpine",
			tcpg.WithDatabase("emailcamp"), tcpg.WithUsername("postgres"), tcpg.WithPassword("postgres"),
			tcpg.BasicWaitStrategies(),
			testcontainers.WithCmd("postgres", "-c", "max_connections=400", "-c", "fsync=off"))
		if err != nil {
			return nil, fmt.Errorf("start postgres container: %w", err)
		}
		dsn, err = c.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			return nil, err
		}
	}
	admin, err := db.Connect(ctx, dsn, 20, log)
	if err != nil {
		return nil, err
	}
	if err := db.Migrate(ctx, admin, migrations.FS, 7_000_000, log); err != nil {
		return nil, err
	}
	api, err := db.Connect(ctx, withUser(dsn, "app_api"), 60, log)
	if err != nil {
		return nil, err
	}
	sys, err := db.Connect(ctx, withUser(dsn, "app_system"), 120, log)
	if err != nil {
		return nil, err
	}
	return &Env{Admin: admin, API: api, System: sys, Log: log}, nil
}

// withUser swaps the credentials in a postgres:// URL.
func withUser(dsn, user string) string {
	at := strings.Index(dsn, "@")
	scheme := strings.Index(dsn, "://")
	return dsn[:scheme+3] + user + ":" + user + dsn[at:]
}

// Tenant creates a tenant with n contacts (all in list "all") and returns
// its id and the contact ids in order.
func (e *Env) Tenant(t testing.TB, n int) (string, []int64) {
	t.Helper()
	ctx := context.Background()
	tenant := "t-" + uuid.NewString()[:8]
	if _, err := e.Admin.Exec(ctx, `INSERT INTO tenants (id, name) VALUES ($1, $1)`, tenant); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Admin.Exec(ctx, `INSERT INTO contacts (tenant_id, email)
		SELECT $1, $1 || '-' || g || '@example.test' FROM generate_series(1, $2::int) g`, tenant, n); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Admin.Exec(ctx, `INSERT INTO contact_lists (tenant_id, id, name) VALUES ($1, 'all', 'all')`, tenant); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Admin.Exec(ctx, `INSERT INTO contact_list_members (tenant_id, list_id, contact_id)
		SELECT tenant_id, 'all', id FROM contacts WHERE tenant_id = $1`, tenant); err != nil {
		t.Fatal(err)
	}
	rows, err := e.Admin.Query(ctx, `SELECT id FROM contacts WHERE tenant_id = $1 ORDER BY id`, tenant)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return tenant, ids
}

// Suppress marks contacts as suppressed (pre-existing, like seed data).
func (e *Env) Suppress(t testing.TB, tenant string, ids ...int64) {
	t.Helper()
	for _, id := range ids {
		if _, err := e.Admin.Exec(context.Background(), `INSERT INTO suppressions (tenant_id, contact_id, reason)
			VALUES ($1, $2, 'imported')`, tenant, id); err != nil {
			t.Fatal(err)
		}
	}
}

// States returns recipient state per contact id for a campaign.
func (e *Env) States(t testing.TB, campaignID string) map[int64]string {
	t.Helper()
	rows, err := e.Admin.Query(context.Background(), `SELECT contact_id, state FROM recipients WHERE campaign_id = $1`, campaignID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[int64]string{}
	for rows.Next() {
		var id int64
		var st string
		if err := rows.Scan(&id, &st); err != nil {
			t.Fatal(err)
		}
		out[id] = st
	}
	return out
}

// RecipientID returns the recipient id for (campaign, contact).
func (e *Env) RecipientID(t testing.TB, campaignID string, contactID int64) int64 {
	t.Helper()
	var id int64
	if err := e.Admin.QueryRow(context.Background(), `SELECT id FROM recipients WHERE campaign_id = $1 AND contact_id = $2`,
		campaignID, contactID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// AssertCountersExact checks that the sharded counters equal a full
// GROUP BY over recipients: the counters never drift.
func (e *Env) AssertCountersExact(t testing.TB, campaignID string) map[string]int64 {
	t.Helper()
	ctx := context.Background()
	actual := map[string]int64{}
	rows, err := e.Admin.Query(ctx, `SELECT state, count(*) FROM recipients WHERE campaign_id = $1 GROUP BY state`, campaignID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s string
		var n int64
		_ = rows.Scan(&s, &n)
		actual[s] = n
	}
	rows.Close()
	counted := map[string]int64{}
	rows, err = e.Admin.Query(ctx, `SELECT state, sum(n)::bigint FROM campaign_counters WHERE campaign_id = $1 GROUP BY state`, campaignID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s string
		var n int64
		_ = rows.Scan(&s, &n)
		if n != 0 {
			counted[s] = n
		}
	}
	rows.Close()
	if fmt.Sprint(actual) != fmt.Sprint(counted) {
		t.Fatalf("counters drifted: group-by=%v counters=%v", actual, counted)
	}
	return actual
}

// Eventually polls cond until true or timeout.
func Eventually(t testing.TB, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting: %s", msg)
}
