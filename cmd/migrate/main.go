// Command migrate applies the application's schema migrations. Safe to run
// concurrently from several places (advisory lock).
package main

import (
	"os"

	"emailcamp/internal/config"
	"emailcamp/internal/db"
	"emailcamp/internal/obs"
	"emailcamp/internal/runtime"
	"emailcamp/migrations"
)

func main() {
	log := obs.NewLogger("migrate")
	ctx, stop := runtime.SignalContext()
	defer stop()
	pool, err := db.Connect(ctx, config.MustString("MIGRATE_DATABASE_URL"), 2, log)
	if err != nil {
		log.Error("connect", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	if err := db.Migrate(ctx, pool, migrations.FS, 7_000_000, log); err != nil {
		log.Error("migrate failed", "err", err)
		os.Exit(1)
	}
	log.Info("migrations complete")
}
