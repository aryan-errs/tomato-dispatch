// Package dispatch offers READY orders to the nearest free rider.
//
// Flow: an order becomes READY → its id goes on the Redis Stream dispatch:jobs → a worker offers it to
// the nearest rider with spare capacity → the rider accepts within the offer TTL, or the expirer marks
// the offer EXPIRED and queues the order again for the next rider. A reconciler re-queues any READY
// order that has neither a rider nor an open offer, so a lost job can't strand an order.
//
// Correctness lives in Postgres, not in timing: the order row is locked first in every transaction that
// touches an order's offers or rider (here and in orders' status changes), partial unique indexes allow
// one PENDING and one ACCEPTED offer per order, and riders.active_load has a CHECK against capacity.
package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/aryan-errs/tomato-dispatch/internal/riders"
)

const (
	stream = "dispatch:jobs"
	group  = "dispatchers"
	// How long a rider who let an offer lapse is skipped for the same order.
	reofferAfter = 2 * time.Minute
)

// Search rings, nearest first. A rider further than the last ring is never offered the order.
var radiiM = []float64{2000, 5000, 8000}

type Dispatcher struct {
	db       *pgxpool.Pool
	rdb      *redis.Client
	riders   *riders.Store
	offerTTL time.Duration
}

func New(db *pgxpool.Pool, rdb *redis.Client, rs *riders.Store, offerTTL time.Duration) *Dispatcher {
	return &Dispatcher{db: db, rdb: rdb, riders: rs, offerTTL: offerTTL}
}

// Enqueue queues an order for dispatch. Duplicate jobs are harmless: offering is idempotent.
func (d *Dispatcher) Enqueue(ctx context.Context, orderID string) error {
	return d.rdb.XAdd(ctx, &redis.XAddArgs{
		// Capped small for a 25 MB Redis: jobs are acked at once, and the reconciler re-queues anything trimmed.
		Stream: stream, MaxLen: 10_000, Approx: true,
		Values: map[string]any{"order_id": orderID},
	}).Err()
}

// Offer tries to offer the order to the nearest rider with spare capacity.
// It returns the rider offered, or "" if the order needs no offer or no rider is free right now.
func (d *Dispatcher) Offer(ctx context.Context, orderID string) (string, error) {
	var lat, lng float64
	var status string
	var riderID *string
	err := d.db.QueryRow(ctx, `SELECT o.status, o.rider_id::text, r.lat, r.lng
		FROM orders o JOIN restaurants r ON r.id = o.restaurant_id WHERE o.id = $1`, orderID).Scan(&status, &riderID, &lat, &lng)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && (status != "READY" || riderID != nil)) {
		return "", nil
	} else if err != nil {
		return "", err
	}

	recent := map[string]bool{}
	rows, err := d.db.Query(ctx, `SELECT rider_id::text FROM dispatch_offers WHERE order_id = $1 AND created_at > now() - $2::interval`,
		orderID, reofferAfter.String())
	if err != nil {
		return "", err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return "", err
	}
	for _, id := range ids {
		recent[id] = true
	}

	seen := map[string]bool{}
	for _, radius := range radiiM {
		near, err := d.riders.Near(ctx, lat, lng, radius, 50)
		if err != nil {
			return "", err
		}
		var candidates []riders.Nearby
		for _, n := range near {
			if !recent[n.ID] && !seen[n.ID] {
				candidates = append(candidates, n)
				seen[n.ID] = true
			}
		}
		if len(candidates) == 0 {
			continue
		}
		rider, err := d.offerTo(ctx, orderID, candidates)
		if errors.Is(err, errSettled) {
			return "", nil
		}
		if err != nil || rider != "" {
			return rider, err
		}
	}
	return "", nil
}

// errSettled means the order no longer needs an offer (moved on, assigned, or already offered).
var errSettled = errors.New("order needs no offer")

// offerTo offers the order to the first candidate, in order, who has spare capacity, in one transaction.
func (d *Dispatcher) offerTo(ctx context.Context, orderID string, candidates []riders.Nearby) (string, error) {
	var chosen string
	err := pgx.BeginFunc(ctx, d.db, func(tx pgx.Tx) error {
		var status string
		var riderID *string
		var open bool
		// Lock the order first: everything else that touches its offers or rider does the same.
		if err := tx.QueryRow(ctx, `SELECT status, rider_id::text FROM orders WHERE id = $1 FOR UPDATE`, orderID).Scan(&status, &riderID); err != nil {
			return err
		}
		// A separate statement on purpose: in READ COMMITTED a subquery inside the locking SELECT uses the
		// snapshot from before the lock wait, and would miss an offer the previous lock holder just committed.
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING')`, orderID).Scan(&open); err != nil {
			return err
		}
		if status != "READY" || riderID != nil || open {
			return errSettled
		}
		for _, c := range candidates {
			// SKIP LOCKED: a rider being assigned elsewhere right now is skipped, never waited on.
			// Open offers count against capacity, so accepting every offer can never exceed it.
			var spare int
			err := tx.QueryRow(ctx, `SELECT capacity - active_load FROM riders WHERE id = $1 FOR UPDATE SKIP LOCKED`, c.ID).Scan(&spare)
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			} else if err != nil {
				return err
			}
			// Counted after taking the lock, in its own statement, for the same snapshot reason as above.
			var pending int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM dispatch_offers WHERE rider_id = $1 AND status = 'PENDING'`, c.ID).Scan(&pending); err != nil {
				return err
			}
			if pending >= spare {
				continue
			}
			var offerID string
			if err := tx.QueryRow(ctx, `INSERT INTO dispatch_offers (order_id, rider_id, distance_m, expires_at)
				VALUES ($1, $2, $3, now() + $4::interval) RETURNING id::text`, orderID, c.ID, c.DistanceM, d.offerTTL.String()).Scan(&offerID); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO order_events (order_id, type, actor_role, data) VALUES ($1, 'OFFER_CREATED', 'system', $2)`,
				orderID, map[string]any{"offer_id": offerID, "rider_id": c.ID, "distance_m": int(c.DistanceM)}); err != nil {
				return err
			}
			chosen = c.ID
			return nil
		}
		return nil
	})
	return chosen, err
}

// ExpireOffers marks overdue PENDING offers EXPIRED and re-queues their orders.
func (d *Dispatcher) ExpireOffers(ctx context.Context) (int, error) {
	var ids []string
	err := pgx.BeginFunc(ctx, d.db, func(tx pgx.Tx) error {
		// Lock the orders first, like everything else that touches offers. SKIP LOCKED: an order busy with an
		// accept or cancel is left for the next run, a second later.
		rows, err := tx.Query(ctx, `SELECT id::text FROM orders
			WHERE id IN (SELECT order_id FROM dispatch_offers WHERE status = 'PENDING' AND expires_at <= now()
				ORDER BY expires_at LIMIT 500)
			FOR UPDATE SKIP LOCKED`)
		if err != nil {
			return err
		}
		locked, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || len(locked) == 0 {
			return err
		}
		// A separate statement, so it sees anything committed before we got the locks.
		rows, err = tx.Query(ctx, `WITH expired AS (
				UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = now()
				WHERE order_id = ANY($1::uuid[]) AND status = 'PENDING' AND expires_at <= now()
				RETURNING id, order_id, rider_id
			), events AS (
				INSERT INTO order_events (order_id, type, actor_role, data)
				SELECT order_id, 'OFFER_EXPIRED', 'system', jsonb_build_object('offer_id', id, 'rider_id', rider_id) FROM expired
			)
			SELECT order_id::text FROM expired`, locked)
		if err != nil {
			return err
		}
		ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	if err != nil {
		return 0, err
	}
	for _, id := range ids {
		if err := d.Enqueue(ctx, id); err != nil {
			return len(ids), err // the reconciler will catch the rest
		}
	}
	return len(ids), nil
}

// Reconcile re-queues READY orders that have no rider and no open offer.
func (d *Dispatcher) Reconcile(ctx context.Context) (int, error) {
	rows, err := d.db.Query(ctx, `SELECT id::text FROM orders o
		WHERE status = 'READY' AND rider_id IS NULL
		AND NOT EXISTS (SELECT 1 FROM dispatch_offers f WHERE f.order_id = o.id AND f.status = 'PENDING')
		ORDER BY ready_at LIMIT 1000`)
	if err != nil {
		return 0, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	for _, id := range ids {
		if err := d.Enqueue(ctx, id); err != nil {
			return 0, err
		}
	}
	return len(ids), nil
}

// Run starts n stream workers plus the expirer and reconciler, and returns when ctx is done.
func (d *Dispatcher) Run(ctx context.Context, workers int) error {
	if err := d.rdb.XGroupCreateMkStream(ctx, stream, group, "$").Err(); err != nil && err.Error() != "BUSYGROUP Consumer Group name already exists" {
		return fmt.Errorf("create consumer group: %w", err)
	}
	host, _ := os.Hostname()
	for i := range workers {
		go d.work(ctx, fmt.Sprintf("%s-%d-%d", host, os.Getpid(), i))
	}
	go every(ctx, time.Second, "expire offers", d.ExpireOffers)
	// shortcut: polls every 2 s instead of reacting to riders freeing up; fine at this scale, event-driven if load grows.
	go every(ctx, 2*time.Second, "reconcile", d.Reconcile)
	<-ctx.Done()
	return nil
}

// work consumes jobs. Each job is acked after one attempt, success or not: retries come from the
// reconciler, so a crashed worker's unacked jobs need no reclaiming.
func (d *Dispatcher) work(ctx context.Context, consumer string) {
	for ctx.Err() == nil {
		res, err := d.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: group, Consumer: consumer, Streams: []string{stream, ">"}, Count: 10, Block: 2 * time.Second,
		}).Result()
		if errors.Is(err, redis.Nil) || ctx.Err() != nil {
			continue
		} else if err != nil {
			slog.Error("dispatch read", "err", err)
			time.Sleep(time.Second)
			continue
		}
		for _, s := range res {
			for _, m := range s.Messages {
				orderID, _ := m.Values["order_id"].(string)
				if rider, err := d.Offer(ctx, orderID); err != nil {
					slog.Error("dispatch offer", "order_id", orderID, "err", err)
				} else if rider != "" {
					slog.Debug("offered", "order_id", orderID, "rider_id", rider)
				}
				d.rdb.XAck(ctx, stream, group, m.ID)
			}
		}
	}
}

func every(ctx context.Context, interval time.Duration, name string, f func(context.Context) (int, error)) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := f(ctx); err != nil && ctx.Err() == nil {
				slog.Error(name, "err", err)
			}
		}
	}
}
