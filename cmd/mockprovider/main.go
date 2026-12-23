// Command mockprovider runs the fake third-party email provider.
package main

import (
	"os"
	"sync"
	"time"

	"emailcamp/internal/config"
	"emailcamp/internal/db"
	"emailcamp/internal/obs"
	"emailcamp/internal/runtime"
	"emailcamp/mockprovider"
	"emailcamp/mockprovider/migrations"
)

func main() {
	log := obs.NewLogger("mockprovider")
	ctx, stop := runtime.SignalContext()
	defer stop()

	pool, err := db.Connect(ctx, config.MustString("PROVIDER_DATABASE_URL"), int32(config.Int("DB_MAX_CONNS", 60)), log)
	if err != nil {
		log.Error("connect db", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	if err := db.Migrate(ctx, pool, migrations.FS, 7_000_001, log); err != nil {
		log.Error("migrate", "err", err)
		os.Exit(1)
	}
	p := mockprovider.New(pool, log, mockprovider.Config{
		DedupeWindow:    config.Duration("DEDUPE_WINDOW", 10*time.Minute),
		WebhookURL:      config.MustString("WEBHOOK_URL"),
		WebhookSecret:   []byte(config.MustString("WEBHOOK_SECRET")),
		WebhookMinDelay: config.Duration("WEBHOOK_MIN_DELAY", time.Second),
		WebhookMaxDelay: config.Duration("WEBHOOK_MAX_DELAY", 60*time.Second),
		DuplicateRate:   config.Float("WEBHOOK_DUPLICATE_RATE", 0.10),
		OutOfOrderRate:  config.Float("WEBHOOK_OUT_OF_ORDER_RATE", 0.10),
		ConflictRate:    config.Float("WEBHOOK_CONFLICT_RATE", 0.30),
		BounceRate:      config.Float("BOUNCE_RATE", 0.08),
		ComplaintRate:   config.Float("COMPLAINT_RATE", 0.02),
	})
	if err := p.InitFaults(ctx, mockprovider.Faults{
		ErrorRate:   config.Float("FAULT_ERROR_RATE", 0),
		TimeoutRate: config.Float("FAULT_TIMEOUT_RATE", 0),
		LatencyMS:   config.Int("FAULT_LATENCY_MS", 0),
	}); err != nil {
		log.Error("init faults", "err", err)
		os.Exit(1)
	}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); p.RunFaultRefresher(ctx) }()
	go func() { defer wg.Done(); p.RunWebhookDispatcher(ctx) }()
	go func() { defer wg.Done(); _ = runtime.Serve(ctx, ":"+config.String("PORT", "8090"), p.Routes(), log) }()
	wg.Wait()
}
