package mockprovider_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"emailcamp/internal/db"
	"emailcamp/internal/providerclient"
	"emailcamp/internal/testutil"
	"emailcamp/mockprovider"
	"emailcamp/mockprovider/migrations"
)

// The provider honours an Idempotency-Key only inside its dedupe window, and
// its sent_log / lookup API are the ground truth.
func TestProviderDedupeWindow(t *testing.T) {
	ctx := context.Background()
	env := testutil.DB(t)
	_, err := env.Admin.Exec(ctx, `DROP SCHEMA IF EXISTS provider CASCADE; CREATE SCHEMA provider`)
	require.NoError(t, err)
	cfg := env.Admin.Config().ConnConfig.Copy()
	dsn := "postgres://" + cfg.User + ":" + cfg.Password + "@" + cfg.Host + ":" + itoa(int(cfg.Port)) + "/" + cfg.Database +
		"?sslmode=disable&search_path=provider"
	pool, err := db.Connect(ctx, dsn, 10, env.Log)
	require.NoError(t, err)
	defer pool.Close()
	require.NoError(t, db.Migrate(ctx, pool, migrations.FS, 99, env.Log))

	p := mockprovider.New(pool, env.Log, mockprovider.Config{
		DedupeWindow: 500 * time.Millisecond, WebhookURL: "http://127.0.0.1:1", WebhookSecret: []byte("s"),
		WebhookMinDelay: time.Hour, WebhookMaxDelay: 2 * time.Hour,
	})
	require.NoError(t, p.InitFaults(ctx, mockprovider.Faults{}))
	srv := httptest.NewServer(p.Routes())
	defer srv.Close()
	c := providerclient.New(srv.URL)
	req := providerclient.SendRequest{To: "a@x.test", Subject: "s", Body: "b", Metadata: map[string]string{"ref": "42"}}

	r1, err := c.Send(ctx, "k1", req)
	require.NoError(t, err)
	r2, err := c.Send(ctx, "k1", req)
	require.NoError(t, err)
	assert.Equal(t, r1.MessageID, r2.MessageID)
	assert.True(t, r2.Replayed)

	msgs, err := c.LookupByRef(ctx, "42")
	require.NoError(t, err)
	assert.Len(t, msgs, 1, "one email inside the window")

	time.Sleep(600 * time.Millisecond) // window expires
	r3, err := c.Send(ctx, "k1", req)
	require.NoError(t, err)
	assert.NotEqual(t, r1.MessageID, r3.MessageID, "after the window the same key sends again")
	msgs, err = c.LookupByRef(ctx, "42")
	require.NoError(t, err)
	assert.Len(t, msgs, 2)
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	s := ""
	for i > 0 {
		s = string(rune('0'+i%10)) + s
		i /= 10
	}
	return s
}
