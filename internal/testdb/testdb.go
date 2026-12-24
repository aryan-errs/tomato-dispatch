// Package testdb opens the integration-test database (TEST_DATABASE_URL) with migrations applied.
package testdb

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/platform"
	"github.com/aryan-errs/tomato-dispatch/migrations"
)

// Open skips the test when no database is reachable.
func Open(t *testing.T) *pgxpool.Pool {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		url = "postgres://localhost:5432/tomato_test?sslmode=disable"
	}
	ctx := context.Background()
	db, err := platform.NewPostgres(ctx, url)
	if err != nil {
		t.Skipf("no test database (%v); run make db-create", err)
	}
	t.Cleanup(db.Close)
	if err := platform.Migrate(ctx, db, migrations.FS); err != nil {
		t.Fatal(err)
	}
	return db
}
