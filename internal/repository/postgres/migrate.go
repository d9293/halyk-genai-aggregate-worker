package postgres

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/database"
	"github.com/pressly/goose/v3/lock"
)

// migrationsTable records which migrations have run. Schema public is shared
// with other applications, so it does not use goose's default name.
const migrationsTable = "aggregation_schema_migration"

// Migrate applies the migrations that have not run yet, as the pool's user, who
// therefore owns the tables. A session advisory lock makes pods starting
// together take turns: the later ones find nothing left to do.
func Migrate(ctx context.Context, pool *pgxpool.Pool, migrations fs.FS) (err error) {
	store, err := database.NewStore(goose.DialectPostgres, migrationsTable)
	if err != nil {
		return fmt.Errorf("create migration store: %w", err)
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("create migration lock: %w", err)
	}

	db := stdlib.OpenDBFromPool(pool)
	defer func() { err = errors.Join(err, db.Close()) }()

	provider, err := goose.NewProvider("", db, migrations,
		goose.WithStore(store), goose.WithSessionLocker(locker))
	if err != nil {
		return fmt.Errorf("create migration provider: %w", err)
	}

	results, err := provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
	for _, result := range results {
		slog.InfoContext(ctx, "migration applied", "file", result.Source.Path, "duration", result.Duration)
	}
	return nil
}
