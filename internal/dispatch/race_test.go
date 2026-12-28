package dispatch

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/orders"
)

// checkInvariants fails if any order in ids has two accepted offers, an accepted offer that doesn't match its
// rider, or any rider whose active_load differs from the orders they actually hold.
func (e *env) checkInvariants(ids []string) {
	e.t.Helper()
	var bad int
	e.must(e.db.QueryRow(e.ctx, `SELECT count(*) FROM (
			SELECT order_id FROM dispatch_offers WHERE order_id = ANY($1::uuid[]) AND status = 'ACCEPTED'
			GROUP BY order_id HAVING count(*) > 1) x`, ids).Scan(&bad))
	if bad > 0 {
		e.t.Errorf("%d orders have two accepted offers", bad)
	}
	e.must(e.db.QueryRow(e.ctx, `SELECT count(*) FROM orders o WHERE o.id = ANY($1::uuid[]) AND o.rider_id IS NOT NULL
		AND NOT EXISTS (SELECT 1 FROM dispatch_offers f WHERE f.order_id = o.id AND f.status = 'ACCEPTED' AND f.rider_id = o.rider_id)`, ids).Scan(&bad))
	if bad > 0 {
		e.t.Errorf("%d orders have a rider without a matching accepted offer", bad)
	}
	e.must(e.db.QueryRow(e.ctx, `SELECT count(*) FROM riders r
		WHERE r.id IN (SELECT rider_id FROM dispatch_offers WHERE order_id = ANY($1::uuid[]))
		AND (r.active_load > r.capacity OR r.active_load <>
			(SELECT count(*) FROM orders o WHERE o.rider_id = r.id AND o.status IN ('READY', 'PICKED_UP')))`, ids).Scan(&bad))
	if bad > 0 {
		e.t.Errorf("%d riders have an active_load that doesn't match their orders", bad)
	}
}

// Many workers offer the same orders at once, then every rider accepts every offer twice at once.
func TestConcurrentOffersAndAccepts(t *testing.T) {
	e := setup(t)
	const nRiders, capacity, nOrders = 20, 2, 60
	var riderIDs []string
	for i := range nRiders {
		riderIDs = append(riderIDs, e.rider(capacity, restLat+float64(i)*0.0001, restLng))
	}
	var orderIDs []string
	for range nOrders {
		orderIDs = append(orderIDs, e.readyOrder())
	}

	var wg sync.WaitGroup
	for range 8 { // 8 workers, each trying every order
		wg.Go(func() {
			for _, o := range orderIDs {
				if _, err := e.d.Offer(e.ctx, o); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()

	var offered int
	e.must(e.db.QueryRow(e.ctx, `SELECT count(*) FROM dispatch_offers WHERE order_id = ANY($1::uuid[])`, orderIDs).Scan(&offered))
	if offered != nRiders*capacity {
		t.Fatalf("%d offers made, want exactly %d (every rider filled to capacity, never past it)", offered, nRiders*capacity)
	}

	var accepted atomic.Int32
	for _, r := range riderIDs {
		for _, o := range e.offers(r) {
			for range 2 {
				wg.Go(func() {
					if code, b := e.accept(r, o["offer_id"].(string)); code == 200 {
						accepted.Add(1)
					} else {
						t.Errorf("accept: %d %v", code, b)
					}
				})
			}
		}
	}
	wg.Wait()

	var assigned int
	e.must(e.db.QueryRow(e.ctx, `SELECT count(*) FROM orders WHERE id = ANY($1::uuid[]) AND rider_id IS NOT NULL`, orderIDs).Scan(&assigned))
	if assigned != nRiders*capacity {
		t.Errorf("%d orders assigned, want %d", assigned, nRiders*capacity)
	}
	e.checkInvariants(orderIDs)
}

// Accepts land exactly as offers expire: each offer ends up accepted or expired, never both.
func TestAcceptRacesExpiry(t *testing.T) {
	e := setup(t)
	var orderIDs, riderIDs []string
	for i := range 30 {
		riderIDs = append(riderIDs, e.rider(1, restLat+float64(i)*0.0001, restLng))
		orderIDs = append(orderIDs, e.readyOrder())
	}
	for _, o := range orderIDs {
		_, err := e.d.Offer(e.ctx, o)
		e.must(err)
	}
	type pending struct{ rider, offer string }
	var all []pending
	for _, r := range riderIDs {
		for _, o := range e.offers(r) {
			all = append(all, pending{r, o["offer_id"].(string)})
		}
	}
	// Expire them all ~now, then race accepts against the expirer.
	_, err := e.db.Exec(e.ctx, `UPDATE dispatch_offers SET expires_at = now() + interval '50 milliseconds' WHERE order_id = ANY($1::uuid[])`, orderIDs)
	e.must(err)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 20 {
			if _, err := e.d.ExpireOffers(e.ctx); err != nil {
				t.Error(err)
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
	for _, p := range all {
		wg.Go(func() {
			time.Sleep(time.Duration(len(p.offer)%7) * 10 * time.Millisecond) // spread around the deadline
			if code, b := e.accept(p.rider, p.offer); code != 200 && code != 409 {
				t.Errorf("accept: %d %v", code, b)
			}
		})
	}
	wg.Wait()

	var both int
	e.must(e.db.QueryRow(e.ctx, `SELECT count(*) FROM dispatch_offers f JOIN orders o ON o.id = f.order_id
		WHERE f.order_id = ANY($1::uuid[]) AND ((f.status = 'EXPIRED' AND o.rider_id = f.rider_id) OR (f.status = 'ACCEPTED' AND o.rider_id IS NULL))`,
		orderIDs).Scan(&both))
	if both > 0 {
		t.Errorf("%d offers are expired but assigned, or accepted but unassigned", both)
	}
	e.checkInvariants(orderIDs)
}

// The restaurant cancels while the rider accepts: either the cancel wins (no assignment) or the accept wins
// and the cancel frees the rider again. The rider's load must come out right both ways.
func TestAcceptRacesCancel(t *testing.T) {
	e := setup(t)
	r := chi.NewRouter()
	r.With(e.a.Middleware).Mount("/api/orders", orders.Routes(e.db, nil))

	var orderIDs []string
	for i := range 30 {
		rider := e.rider(1, restLat+float64(i)*0.0001, restLng)
		o := e.readyOrder()
		orderIDs = append(orderIDs, o)
		got, err := e.d.Offer(e.ctx, o)
		e.must(err)
		if got != rider {
			// Any free rider is fine; find the one it went to.
			rider = got
		}
		offerID := e.offers(rider)[0]["offer_id"].(string)
		var restID string
		e.must(e.db.QueryRow(e.ctx, `SELECT restaurant_id::text FROM orders WHERE id = $1`, o).Scan(&restID))
		restTok, _ := e.a.Issue(restID, auth.Restaurant)

		var wg sync.WaitGroup
		wg.Go(func() { e.accept(rider, offerID) })
		wg.Go(func() {
			req := httptest.NewRequest("POST", "/api/orders/"+o+"/status", strings.NewReader(`{"status": "CANCELLED"}`))
			req.Header.Set("Authorization", "Bearer "+restTok)
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != 200 {
				t.Errorf("cancel: %d %s", rec.Code, rec.Body)
			}
		})
		wg.Wait()
	}
	var loaded int
	e.must(e.db.QueryRow(e.ctx, `SELECT count(*) FROM riders WHERE active_load > 0
		AND id IN (SELECT rider_id FROM dispatch_offers WHERE order_id = ANY($1::uuid[]))`, orderIDs).Scan(&loaded))
	if loaded > 0 {
		t.Errorf("%d riders still loaded with cancelled orders", loaded)
	}
	e.checkInvariants(orderIDs)
}

// The expirer must take the order lock before the offer, like accept does. Taking the offer first can deadlock:
// accept holds the order and wants the offer, the expirer holds the offer and wants the order.
func TestExpirerNeverWaitsForAnOrderLock(t *testing.T) {
	e := setup(t)
	rider := e.rider(1, restLat, restLng)
	o := e.readyOrder()
	got, err := e.d.Offer(e.ctx, o)
	e.must(err)
	if got != rider {
		t.Fatalf("offered to %q, want %q", got, rider)
	}
	_, err = e.db.Exec(e.ctx, `UPDATE dispatch_offers SET expires_at = now() - interval '1 second' WHERE order_id = $1`, o)
	e.must(err)
	offerStatus := func() (s string) {
		e.must(e.db.QueryRow(e.ctx, `SELECT status FROM dispatch_offers WHERE order_id = $1`, o).Scan(&s))
		return s
	}

	tx, err := e.db.Begin(e.ctx) // stands in for an accept in progress
	e.must(err)
	defer tx.Rollback(e.ctx)
	_, err = tx.Exec(e.ctx, `SELECT 1 FROM orders WHERE id = $1 FOR UPDATE`, o)
	e.must(err)

	ctx, cancel := context.WithTimeout(e.ctx, 3*time.Second)
	defer cancel()
	if _, err := e.d.ExpireOffers(ctx); err != nil {
		t.Fatalf("expirer blocked on a locked order: %v", err)
	}
	if s := offerStatus(); s != "PENDING" {
		t.Fatalf("offer is %s while its order is locked, want PENDING", s)
	}

	e.must(tx.Rollback(e.ctx))
	_, err = e.d.ExpireOffers(e.ctx)
	e.must(err)
	if s := offerStatus(); s != "EXPIRED" {
		t.Fatalf("offer is %s after the lock is released, want EXPIRED", s)
	}
}
