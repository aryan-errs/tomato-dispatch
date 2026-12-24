// Package ratelimit caps requests per authenticated user with a fixed one-minute window in Redis.
//
// Keyed by user, never by IP: a test harness (or an office NAT) sends many users' traffic from one address.
package ratelimit

import (
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/httpx"
)

var errLimited = httpx.NewError(http.StatusTooManyRequests, "RATE_LIMITED", "too many requests; retry after the Retry-After seconds")

// PerMinute allows each user `limit` requests per minute in this scope. Use after auth.Middleware.
// If Redis is unreachable it lets requests through: availability beats limiting.
func PerMinute(rdb *redis.Client, scope string, limit int64) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			now := time.Now()
			window := now.Unix() / 60
			key := "rl:" + scope + ":" + auth.FromContext(r.Context()).ID + ":" + strconv.FormatInt(window, 10)
			var n *redis.IntCmd
			_, err := rdb.Pipelined(r.Context(), func(p redis.Pipeliner) error {
				n = p.Incr(r.Context(), key)
				p.Expire(r.Context(), key, 2*time.Minute)
				return nil
			})
			if err != nil {
				slog.WarnContext(r.Context(), "rate limiter unavailable, allowing request", "err", err)
			} else if n.Val() > limit {
				w.Header().Set("Retry-After", strconv.FormatInt((window+1)*60-now.Unix(), 10))
				httpx.WriteError(w, r, errLimited)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
