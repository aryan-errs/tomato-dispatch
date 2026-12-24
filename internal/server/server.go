// Package server builds the HTTP router and wires the feature modules into it.
package server

import (
	"context"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/config"
	"github.com/aryan-errs/tomato-dispatch/internal/dispatch"
	"github.com/aryan-errs/tomato-dispatch/internal/docs"
	"github.com/aryan-errs/tomato-dispatch/internal/eval"
	"github.com/aryan-errs/tomato-dispatch/internal/httpx"
	"github.com/aryan-errs/tomato-dispatch/internal/orders"
	"github.com/aryan-errs/tomato-dispatch/internal/payments"
	"github.com/aryan-errs/tomato-dispatch/internal/ratelimit"
	"github.com/aryan-errs/tomato-dispatch/internal/riders"
	"github.com/aryan-errs/tomato-dispatch/internal/support"
	"github.com/aryan-errs/tomato-dispatch/internal/tracking"
)

type Deps struct {
	Config   config.Config
	DB       *pgxpool.Pool
	Redis    *redis.Client
	Riders   *riders.Store
	Dispatch *dispatch.Dispatcher
	Support  *support.Service
}

func NewRouter(d Deps) http.Handler {
	a := auth.New(d.Config.JWTSecret, d.Config.JWTTTL)
	r := chi.NewRouter()
	r.Use(middleware.RequestID, middleware.RealIP, middleware.Recoverer)

	r.NotFound(func(w http.ResponseWriter, r *http.Request) { httpx.WriteError(w, r, httpx.ErrNotFound) })
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteError(w, r, httpx.NewError(http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed on this path"))
	})

	r.Get("/healthz", health(d))
	r.Mount("/docs", docs.Handler())

	// Generous per-user caps; nothing per IP (see ratelimit). Support calls cost money, so they get a tighter one.
	limit := ratelimit.PerMinute(d.Redis, "api", 1200) // 20/s per user: far above any real client or test harness
	r.Route("/api", func(api chi.Router) {
		if d.Config.EvalEnabled {
			api.Post("/eval/actors", eval.Handler(d.DB, a))
		}
		orderRoutes := orders.Routes(d.DB, func(ctx context.Context, orderID, status string) error {
			_ = tracking.Notify(ctx, d.Redis, orderID) // best effort: trackers also see it on the next ping
			if status == orders.Ready {
				return d.Dispatch.Enqueue(ctx, orderID)
			}
			return nil
		})
		orderRoutes.Get("/{id}/track", tracking.Handler(d.DB, d.Redis, d.Riders))
		api.With(a.Middleware, limit).Mount("/orders", orderRoutes)
		api.With(a.Middleware, limit).Route("/riders/{id}", func(r chi.Router) {
			r.Use(riders.Self)
			r.Post("/location", d.Riders.Location())
			r.Get("/offers", d.Dispatch.Offers())
			r.Post("/offers/{offerId}/accept", d.Dispatch.Accept())
		})
		api.With(a.Middleware, auth.Require(auth.Customer, auth.Admin), ratelimit.PerMinute(d.Redis, "support", 20)).Post("/support/ask", d.Support.Ask())
		api.With(a.Middleware, auth.Require(auth.Admin), limit).Get("/admin/delays", d.Support.Delays())
		api.Post("/payments/webhook", payments.Handler(d.DB, d.Config.WebhookSecret, d.Config.WebhookTolerance)) // signed, no JWT
	})
	return r
}

// health reports whether Postgres and Redis are reachable.
func health(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		checks := map[string]string{"postgres": "ok", "redis": "ok"}
		status := http.StatusOK
		if err := d.DB.Ping(ctx); err != nil {
			checks["postgres"], status = err.Error(), http.StatusServiceUnavailable
		}
		if err := d.Redis.Ping(ctx).Err(); err != nil {
			checks["redis"], status = err.Error(), http.StatusServiceUnavailable
		}
		httpx.JSON(w, status, map[string]any{"status": map[bool]string{true: "ok", false: "degraded"}[status == http.StatusOK], "checks": checks})
	}
}
