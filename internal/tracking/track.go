package tracking

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/aryan-errs/tomato-dispatch/internal/httpx"
	"github.com/aryan-errs/tomato-dispatch/internal/orders"
	"github.com/aryan-errs/tomato-dispatch/internal/riders"
)

func orderChannel(orderID string) string { return "order:" + orderID }

// Notify tells live trackers that an order changed; they re-read it from Postgres.
func Notify(ctx context.Context, rdb *redis.Client, orderID string) error {
	return rdb.Publish(ctx, orderChannel(orderID), "changed").Err()
}

// Update is the data of every SSE event: the full current picture, so a client only keeps the latest.
type Update struct {
	OrderID       string        `json:"order_id"`
	Status        string        `json:"status"`
	RiderID       *string       `json:"rider_id"`
	RiderLocation *orders.Point `json:"rider_location"`
	ETASeconds    *int          `json:"eta_seconds"`
	ETAAt         *time.Time    `json:"eta_at"`
	At            time.Time     `json:"at"`
}

const heartbeat = 15 * time.Second

// Handler serves GET /api/orders/{id}/track as Server-Sent Events.
// Events: "snapshot" first, then "status" on each status change and "location" on each rider ping.
// The stream ends after DELIVERED or CANCELLED.
func Handler(db *pgxpool.Pool, rdb *redis.Client, rs *riders.Store) http.HandlerFunc {
	return httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		ctx := r.Context()
		flusher, ok := w.(http.Flusher)
		if !ok {
			return httpx.ErrInternal
		}
		o, err := orders.Visible(r, db)
		if err != nil {
			return err
		}
		// Subscribe before reading state, so no change can slip in between.
		// shortcut: one Redis connection per open stream; a shared in-process fan-out scales further.
		sub := rdb.Subscribe(ctx, orderChannel(o.ID))
		defer sub.Close()
		if _, err := sub.Receive(ctx); err != nil { // wait for the subscription to be live
			return err
		}
		if o, err = orders.Load(ctx, db, o.ID); err != nil {
			return err
		}

		var pos *orders.Point
		watching := ""
		follow := func() error { // (re)attach to the assigned rider's channel and position
			if o.RiderID == nil || *o.RiderID == watching {
				return nil
			}
			if watching != "" {
				_ = sub.Unsubscribe(ctx, riders.Channel(watching))
			}
			watching = *o.RiderID
			if err := sub.Subscribe(ctx, riders.Channel(watching)); err != nil {
				return err
			}
			lat, lng, ok, err := rs.Position(ctx, watching)
			pos = nil
			if ok {
				pos = &orders.Point{Lat: lat, Lng: lng}
			}
			return err
		}
		if err := follow(); err != nil {
			return err
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no") // proxies must not buffer the stream
		w.WriteHeader(http.StatusOK)

		send := func(event string) bool {
			now := time.Now()
			u := Update{OrderID: o.ID, Status: o.Status, RiderID: o.RiderID, At: now}
			if o.Status == orders.Ready || o.Status == orders.PickedUp {
				u.RiderLocation = pos
			}
			if eta := ETA(o, u.RiderLocation, now); eta != nil {
				secs, at := int(eta.Seconds()), now.Add(*eta)
				u.ETASeconds, u.ETAAt = &secs, &at
			}
			data, _ := json.Marshal(u)
			if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data); err != nil {
				return false
			}
			flusher.Flush()
			return o.Status != orders.Delivered && o.Status != orders.Cancelled
		}
		if !send("snapshot") {
			return nil
		}

		tick := time.NewTicker(heartbeat)
		defer tick.Stop()
		msgs := sub.Channel()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-tick.C:
				if _, err := fmt.Fprint(w, ": keep-alive\n\n"); err != nil {
					return nil
				}
				flusher.Flush()
			case m, ok := <-msgs:
				if !ok {
					return nil
				}
				event := "status"
				if m.Channel == orderChannel(o.ID) {
					if o, err = orders.Load(ctx, db, o.ID); err != nil {
						slog.ErrorContext(ctx, "track reload", "order_id", o.ID, "err", err)
						return nil
					}
					if err := follow(); err != nil {
						return nil
					}
				} else {
					var p orders.Point
					if json.Unmarshal([]byte(m.Payload), &p) != nil {
						continue
					}
					pos, event = &p, "location"
				}
				if !send(event) {
					return nil
				}
			}
		}
	})
}
