package dispatch

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/riders"
	"github.com/aryan-errs/tomato-dispatch/internal/testdb"
)

const restLat, restLng = 12.97, 77.59

type env struct {
	t   *testing.T
	ctx context.Context
	db  *pgxpool.Pool
	rs  *riders.Store
	d   *Dispatcher
	a   *auth.Auth
	srv http.Handler
}

func setup(t *testing.T) *env {
	db, rdb := testdb.Open(t), testdb.Redis(t, 14)
	rs := riders.NewStore(rdb, db, time.Minute)
	d := New(db, rdb, rs, 30*time.Second)
	a := auth.New("test-secret-0123456789abcdef0123456789", time.Hour)
	r := chi.NewRouter()
	r.With(a.Middleware).Route("/api/riders/{id}", func(r chi.Router) {
		r.Use(riders.Self)
		r.Get("/offers", d.Offers())
		r.Post("/offers/{offerId}/accept", d.Accept())
	})
	return &env{t, context.Background(), db, rs, d, a, r}
}

func (e *env) must(err error) {
	e.t.Helper()
	if err != nil {
		e.t.Fatal(err)
	}
}

// rider creates a rider with the given capacity, online at a point.
func (e *env) rider(capacity int, lat, lng float64) string {
	var id string
	e.must(e.db.QueryRow(e.ctx, `WITH u AS (INSERT INTO users (role, name) VALUES ('rider', 't') RETURNING id)
		INSERT INTO riders (id, capacity) SELECT id, $1 FROM u RETURNING id::text`, capacity).Scan(&id))
	e.must(e.rs.Ping(e.ctx, id, lat, lng))
	return id
}

// readyOrder creates a paid READY order at a restaurant at restLat, restLng.
func (e *env) readyOrder() string {
	var id string
	e.must(e.db.QueryRow(e.ctx, `
		WITH c AS (INSERT INTO users (role, name) VALUES ('customer', 't') RETURNING id),
		     ru AS (INSERT INTO users (role, name) VALUES ('restaurant', 't') RETURNING id),
		     r AS (INSERT INTO restaurants (id, lat, lng) SELECT id, $1, $2 FROM ru RETURNING id)
		INSERT INTO orders (customer_id, restaurant_id, items, total, dropoff_lat, dropoff_lng, status, payment_status, ready_at)
		SELECT c.id, r.id, '[]', 100, 12.98, 77.6, 'READY', 'PAID', now() FROM c, r RETURNING id::text`, restLat, restLng).Scan(&id))
	return id
}

func (e *env) offers(rider string) []map[string]any {
	tok, _ := e.a.Issue(rider, auth.Rider)
	req := httptest.NewRequest("GET", "/api/riders/"+rider+"/offers", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	e.srv.ServeHTTP(rec, req)
	var out struct{ Offers []map[string]any }
	e.must(json.Unmarshal(rec.Body.Bytes(), &out))
	return out.Offers
}

func (e *env) accept(rider, offerID string) (int, map[string]any) {
	tok, _ := e.a.Issue(rider, auth.Rider)
	req := httptest.NewRequest("POST", "/api/riders/"+rider+"/offers/"+offerID+"/accept", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	e.srv.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func errCode(b map[string]any) any {
	if e, ok := b["error"].(map[string]any); ok {
		return e["code"]
	}
	return nil
}

func (e *env) load(rider string) int {
	var n int
	e.must(e.db.QueryRow(e.ctx, `SELECT active_load FROM riders WHERE id = $1`, rider).Scan(&n))
	return n
}

func TestOfferNearestThenAccept(t *testing.T) {
	e := setup(t)
	near := e.rider(2, 12.9710, 77.5900) // ~110 m
	_ = e.rider(2, 12.9800, 77.5900)     // ~1.1 km
	order := e.readyOrder()

	got, err := e.d.Offer(e.ctx, order)
	e.must(err)
	if got != near {
		t.Fatalf("offered to %s, want the nearest rider %s", got, near)
	}
	// A second dispatch job for the same order is a no-op while the offer is open.
	if again, _ := e.d.Offer(e.ctx, order); again != "" {
		t.Fatalf("second offer went to %s", again)
	}
	list := e.offers(near)
	if len(list) != 1 || list[0]["order_id"] != order || list[0]["offer_id"] == nil {
		t.Fatalf("offers = %v", list)
	}
	offerID := list[0]["offer_id"].(string)

	code, body := e.accept(near, offerID)
	if code != 200 || body["order"].(map[string]any)["rider_id"] != near {
		t.Fatalf("accept: %d %v", code, body)
	}
	if e.load(near) != 1 {
		t.Errorf("load = %d, want 1", e.load(near))
	}
	if code, _ := e.accept(near, offerID); code != 200 {
		t.Errorf("retried accept: %d, want 200", code)
	}
	if e.load(near) != 1 {
		t.Errorf("retried accept changed load to %d", e.load(near))
	}
	if len(e.offers(near)) != 0 {
		t.Error("accepted offer still listed")
	}
}

func TestLateAcceptMovesToNextRider(t *testing.T) {
	e := setup(t)
	first := e.rider(2, 12.9710, 77.5900)
	second := e.rider(2, 12.9750, 77.5900)
	order := e.readyOrder()

	got, err := e.d.Offer(e.ctx, order)
	e.must(err)
	if got != first {
		t.Fatalf("offered to %s, want %s", got, first)
	}
	offerID := e.offers(first)[0]["offer_id"].(string)
	e.must(func() error {
		_, err := e.db.Exec(e.ctx, `UPDATE dispatch_offers SET expires_at = now() - interval '1 second' WHERE id = $1`, offerID)
		return err
	}())

	// Past its expiry but before the expirer runs: still refused.
	if code, b := e.accept(first, offerID); code != 409 || errCode(b) != "OFFER_EXPIRED" {
		t.Fatalf("late accept: %d %v", code, b)
	}
	n, err := e.d.ExpireOffers(e.ctx)
	e.must(err)
	if n < 1 {
		t.Fatalf("expired %d offers", n)
	}
	if got, _ := e.d.Offer(e.ctx, order); got != second {
		t.Fatalf("after expiry offered to %s, want the next rider %s", got, second)
	}
	if code, b := e.accept(first, offerID); code != 409 || errCode(b) != "OFFER_EXPIRED" {
		t.Errorf("accept after expiry: %d %v", code, b)
	}
	if e.load(first) != 0 {
		t.Errorf("late rider got the order")
	}
}

func TestCapacityAndAvailability(t *testing.T) {
	e := setup(t)
	full := e.rider(1, 12.9705, 77.5900)
	e.must(func() error {
		_, err := e.db.Exec(e.ctx, `UPDATE riders SET active_load = 1 WHERE id = $1`, full)
		return err
	}())
	tooFar := e.rider(2, 13.1000, 77.5900) // ~14 km, outside every ring
	capTwo := e.rider(2, 12.9720, 77.5900)

	a, b, c := e.readyOrder(), e.readyOrder(), e.readyOrder()
	for _, o := range []string{a, b} {
		got, err := e.d.Offer(e.ctx, o)
		e.must(err)
		if got != capTwo {
			t.Fatalf("offered %s to %s, want %s (full and far riders skipped)", o, got, capTwo)
		}
	}
	// capTwo now holds two open offers: nobody is left for the third order.
	if got, _ := e.d.Offer(e.ctx, c); got != "" {
		t.Fatalf("third order offered to %s; full=%s far=%s", got, full, tooFar)
	}
	// Reconcile re-queues the waiting order (other tests' leftovers may be queued too).
	n, err := e.d.Reconcile(e.ctx)
	e.must(err)
	if n < 1 {
		t.Errorf("reconcile queued %d orders, want at least the unoffered one", n)
	}
}

func TestCancelledOrderCantBeAccepted(t *testing.T) {
	e := setup(t)
	r := e.rider(2, 12.9710, 77.5900)
	order := e.readyOrder()
	_, err := e.d.Offer(e.ctx, order)
	e.must(err)
	offerID := e.offers(r)[0]["offer_id"].(string)
	// What orders' cancel does: status first, then withdraw open offers.
	e.must(func() error {
		_, err := e.db.Exec(e.ctx, `WITH o AS (UPDATE orders SET status = 'CANCELLED' WHERE id = $1)
			UPDATE dispatch_offers SET status = 'CANCELLED' WHERE order_id = $1 AND status = 'PENDING'`, order)
		return err
	}())
	if code, b := e.accept(r, offerID); code != 409 || errCode(b) != "OFFER_CLOSED" {
		t.Fatalf("accept on cancelled order: %d %v", code, b)
	}
	other := e.rider(2, 12.9711, 77.5900)
	if code, _ := e.accept(other, offerID); code != 404 {
		t.Errorf("another rider accepting: %d, want 404", code)
	}
}

func TestEnqueue(t *testing.T) {
	e := setup(t)
	order := e.readyOrder()
	e.must(e.d.Enqueue(e.ctx, order))
	msgs, err := e.d.rdb.XRange(e.ctx, stream, "-", "+").Result()
	e.must(err)
	if len(msgs) != 1 || msgs[0].Values["order_id"] != order {
		t.Fatalf("stream = %+v, want one job for %s", msgs, order)
	}
}
