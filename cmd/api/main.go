// Command api serves the public REST API and the provider webhook endpoint.
package main

import (
	"os"

	"emailcamp/internal/api"
	"emailcamp/internal/campaign"
	"emailcamp/internal/config"
	"emailcamp/internal/db"
	"emailcamp/internal/obs"
	"emailcamp/internal/runtime"
	"emailcamp/internal/webhook"
)

func main() {
	log := obs.NewLogger("api")
	ctx, stop := runtime.SignalContext()
	defer stop()

	// Tenant-facing requests run as app_api (row-level security enforced).
	tenantPool, err := db.Connect(ctx, config.MustString("API_DATABASE_URL"), int32(config.Int("API_DB_MAX_CONNS", 40)), log)
	if err != nil {
		log.Error("connect tenant pool", "err", err)
		os.Exit(1)
	}
	defer tenantPool.Close()
	// Webhooks are cross-tenant (the event names the recipient) and run as app_system.
	systemPool, err := db.Connect(ctx, config.MustString("SYSTEM_DATABASE_URL"), int32(config.Int("SYSTEM_DB_MAX_CONNS", 40)), log)
	if err != nil {
		log.Error("connect system pool", "err", err)
		os.Exit(1)
	}
	defer systemPool.Close()

	srv := &api.Server{
		Campaigns: &campaign.Service{
			Pool: tenantPool, Log: log,
			CancelDrainTimeout: config.Duration("CANCEL_DRAIN_TIMEOUT", 45e9),
		},
		Webhooks: &webhook.Handler{Pool: systemPool, Log: log, Secret: []byte(config.MustString("WEBHOOK_SECRET"))},
		Log:      log,
	}
	if err := runtime.Serve(ctx, ":"+config.String("PORT", "8080"), srv.Routes(), log); err != nil {
		log.Error("server failed", "err", err)
		os.Exit(1)
	}
}
