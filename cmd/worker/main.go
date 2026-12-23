// Command worker consumes expansion and send work from Pub/Sub.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"

	"emailcamp/internal/config"
	"emailcamp/internal/db"
	"emailcamp/internal/expand"
	"emailcamp/internal/obs"
	"emailcamp/internal/providerclient"
	"emailcamp/internal/queue"
	"emailcamp/internal/runtime"
	"emailcamp/internal/send"
)

func main() {
	log := obs.NewLogger("worker")
	ctx, stop := runtime.SignalContext()
	defer stop()

	pool, err := db.Connect(ctx, config.MustString("SYSTEM_DATABASE_URL"), int32(config.Int("DB_MAX_CONNS", 80)), log)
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
	bus.DuplicateRate = config.Float("CHAOS_DUPLICATE_DELIVERY_RATE", 0)

	exp := &expand.Expander{Pool: pool, Log: log, ChunkSize: config.Int("CHUNK_SIZE", 1000)}
	snd := send.NewSender(pool, providerclient.New(config.MustString("PROVIDER_URL")), log, send.Config{
		Owner:          obs.InstanceID(),
		Lease:          config.Duration("LEASE_DURATION", 30e9),
		SafetyMargin:   config.Duration("LEASE_SAFETY_MARGIN", 5e9),
		BatchSize:      config.Int("CLAIM_BATCH_SIZE", 100),
		Concurrency:    config.Int("SEND_CONCURRENCY", 128),
		RequestTimeout: config.Duration("PROVIDER_REQUEST_TIMEOUT", 5e9),
		DedupeSafeAge:  config.Duration("DEDUPE_SAFE_AGE", 9*60e9),
	})

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		_ = bus.Receive(ctx, queue.TopicExpand, config.Int("EXPAND_CONCURRENCY", 4), func(ctx context.Context, data []byte) error {
			var m queue.ExpandMsg
			if err := json.Unmarshal(data, &m); err != nil || m.CampaignID == "" {
				log.Error("dropping malformed expand message", "data", string(data))
				return nil // poison message: ack it, never loop on it
			}
			if err := exp.Run(ctx, m.CampaignID); err != nil {
				return fmt.Errorf("expand %s: %w", m.CampaignID, err)
			}
			return nil
		})
	}()
	go func() {
		defer wg.Done()
		_ = bus.Receive(ctx, queue.TopicSend, config.Int("CHUNK_CONCURRENCY", 8), func(ctx context.Context, data []byte) error {
			var m queue.SendMsg
			if err := json.Unmarshal(data, &m); err != nil || m.CampaignID == "" {
				log.Error("dropping malformed send message", "data", string(data))
				return nil
			}
			if err := snd.ProcessChunk(ctx, m.CampaignID, m.Chunk); err != nil {
				return fmt.Errorf("send %s/%d: %w", m.CampaignID, m.Chunk, err)
			}
			return nil
		})
	}()
	go func() {
		defer wg.Done()
		_ = runtime.Serve(ctx, ":"+config.String("PORT", "8081"), runtime.Health(), log)
	}()
	log.Info("worker started")
	wg.Wait()
}
