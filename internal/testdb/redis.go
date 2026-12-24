package testdb

import (
	"context"
	"os"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/aryan-errs/tomato-dispatch/internal/platform"
)

// Redis opens TEST_REDIS_URL (default db 15 on localhost), flushes it, and skips the test when unreachable.
func Redis(t *testing.T) *redis.Client {
	url := os.Getenv("TEST_REDIS_URL")
	if url == "" {
		url = "redis://localhost:6379/15"
	}
	ctx := context.Background()
	rdb, err := platform.NewRedis(ctx, url)
	if err != nil {
		t.Skipf("no test redis (%v); run brew services start redis", err)
	}
	t.Cleanup(func() { rdb.Close() })
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	return rdb
}
