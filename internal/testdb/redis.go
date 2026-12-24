package testdb

import (
	"context"
	"os"
	"strconv"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/aryan-errs/tomato-dispatch/internal/platform"
)

// Redis opens logical database db on TEST_REDIS_URL (default localhost:6379), flushes it, and skips
// the test when unreachable. Give each test package its own db: packages run in parallel.
func Redis(t *testing.T, db int) *redis.Client {
	url := os.Getenv("TEST_REDIS_URL")
	if url == "" {
		url = "redis://localhost:6379"
	}
	ctx := context.Background()
	rdb, err := platform.NewRedis(ctx, url+"/"+strconv.Itoa(db))
	if err != nil {
		t.Skipf("no test redis (%v); run brew services start redis", err)
	}
	t.Cleanup(func() { rdb.Close() })
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	return rdb
}
