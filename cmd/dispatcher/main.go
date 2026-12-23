// Command dispatcher relays the outbox to Pub/Sub and runs maintenance loops.
package main

import (
	"os"
	"sync"
	"time"

	"emailcamp/internal/config"
	"emailcamp/internal/db"
	"emailcamp/internal/dispatcher"
	"emailcamp/internal/obs"
	"emailcamp/internal/outbox"
	"emailcamp/internal/providerclient"
	"emailcamp/internal/queue"
	"emailcamp/internal/runtime"
)

func main() {
	log := obs.NewLogger("dispatcher")
	ctx, stop := runtime.SignalContext()
	defer stop()

	pool, err := db.Connect(ctx, config.MustString("SYSTEM_DATABASE_URL"), int32(config.Int("DB_MAX_CONNS", 20)), log)
	if err != nil {
		log.Error("connect db", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	bus, err := queue.New(ctx, config.String("PUBSUB_PROJECT_ID", "emailcamp-local"), log)
	if err != nil {
		log.Error("connect pubsub", "err", err)
		os.Exit(1)
	}
	defer bus.Close()
	bus.DuplicateRate = config.Float("CHAOS_DUPLICATE_PUBLISH_RATE", 0)

	relay := &outbox.Relay{Pool: pool, Pub: bus, Log: log, BatchSize: 500, Interval: 100 * time.Millisecond}
	d := &dispatcher.Dispatcher{
		Pool: pool, Provider: providerclient.New(config.MustString("PROVIDER_URL")), Log: log, Owner: obs.InstanceID(),
		Interval:      config.Duration("DISPATCH_INTERVAL", 2*time.Second),
		ChunkStale:    config.Duration("CHUNK_STALE", 20*time.Second),
		ExpandStale:   config.Duration("EXPAND_STALE", 30*time.Second),
		CancelTimeout: config.Duration("CANCEL_DRAIN_TIMEOUT", 45*time.Second),
	}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); relay.Run(ctx) }()
	go func() { defer wg.Done(); d.Run(ctx) }()
	go func() {
		defer wg.Done()
		_ = runtime.Serve(ctx, ":"+config.String("PORT", "8082"), runtime.Health(), log)
	}()
	log.Info("dispatcher started")
	wg.Wait()
}
