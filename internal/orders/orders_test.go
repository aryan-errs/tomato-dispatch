package orders

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/testdb"
)

type env struct {
	t   *testing.T
	db  *pgxpool.Pool
	a   *auth.Auth
	srv http.Handler
}

func setup(t *testing.T) *env {
	db := testdb.Open(t)
	a := auth.New("test-secret-0123456789abcdef0123456789", time.Hour)
	r := chi.NewRouter()
	r.With(a.Middleware).Mount("/api/orders", Routes(db, nil))
	return &env{t, db, a, r}
}

// actor inserts a user of the given role and returns their id and token.
func (e *env) actor(role auth.Role) (string, string) {
	ctx := context.Background()
	var id string
	if err := e.db.QueryRow(ctx, `INSERT INTO users (role, name) VALUES ($1, 'test') RETURNING id::text`, role).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	switch role {
	case auth.Restaurant:
		_, _ = e.db.Exec(ctx, `INSERT INTO restaurants (id, lat, lng) VALUES ($1, 12.97, 77.59)`, id)
	case auth.Rider:
		_, _ = e.db.Exec(ctx, `INSERT INTO riders (id, capacity) VALUES ($1, 2)`, id)
	}
	tok, _ := e.a.Issue(id, role)
	return id, tok
}

func (e *env) do(method, path, token, key, body string) (int, map[string]any) {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	e.srv.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func errCode(body map[string]any) any {
	if e, ok := body["error"].(map[string]any); ok {
		return e["code"]
	}
	return nil
}

func (e *env) place(customer, restaurantID, key string) string {
	code, body := e.do("POST", "/api/orders", customer, key,
		`{"restaurant_id": "`+restaurantID+`", "items": [{"name": "dosa", "quantity": 2, "price": 120.5}], "dropoff": {"lat": 12.98, "lng": 77.6}}`)
	if code != 201 {
		e.t.Fatalf("place: %d %v", code, body)
	}
	return body["id"].(string)
}

func (e *env) status(id, token, to string) (int, map[string]any) {
	return e.do("POST", "/api/orders/"+id+"/status", token, "", `{"status": "`+to+`"}`)
}

func (e *env) exec(sql string, args ...any) {
	if _, err := e.db.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatal(err)
	}
}

func TestCreateIsIdempotent(t *testing.T) {
	e := setup(t)
	_, cust := e.actor(auth.Customer)
	rest, _ := e.actor(auth.Restaurant)
	key := "key-" + time.Now().Format(time.RFC3339Nano)
	body := `{"restaurant_id": "` + rest + `", "items": [{"name": "dosa", "quantity": 2, "price": 120.5}], "note": "extra fields are ignored"}`

	code, first := e.do("POST", "/api/orders", cust, key, body)
	if code != 201 || first["status"] != "PLACED" || first["total"] != 241.0 {
		t.Fatalf("create: %d %v", code, first)
	}
	code, again := e.do("POST", "/api/orders", cust, key, body)
	if code != 201 || again["id"] != first["id"] {
		t.Fatalf("replay: %d %v, want the same order", code, again)
	}
	code, diff := e.do("POST", "/api/orders", cust, key, strings.Replace(body, `"quantity": 2`, `"quantity": 3`, 1))
	if code != 422 || errCode(diff) != "IDEMPOTENCY_KEY_REUSED" {
		t.Fatalf("reused key: %d %v", code, diff)
	}
	if code, b := e.do("POST", "/api/orders", cust, "", body); code != 400 || errCode(b) != "IDEMPOTENCY_KEY_REQUIRED" {
		t.Fatalf("no key: %d %v", code, b)
	}

	// 20 simultaneous retries of one request make exactly one order.
	key2 := key + "-concurrent"
	var wg sync.WaitGroup
	ids := make(chan any, 20)
	for range 20 {
		wg.Go(func() {
			code, b := e.do("POST", "/api/orders", cust, key2, body)
			if code != 201 {
				t.Errorf("concurrent: %d %v", code, b)
			}
			ids <- b["id"]
		})
	}
	wg.Wait()
	close(ids)
	seen := map[any]bool{}
	for id := range ids {
		seen[id] = true
	}
	if len(seen) != 1 {
		t.Fatalf("concurrent retries made %d orders", len(seen))
	}
}

func TestCreateValidation(t *testing.T) {
	e := setup(t)
	_, cust := e.actor(auth.Customer)
	rest, restTok := e.actor(auth.Restaurant)
	for name, body := range map[string]string{
		"no items":         `{"restaurant_id": "` + rest + `", "items": []}`,
		"unknown rest":     `{"restaurant_id": "00000000-0000-0000-0000-000000000000", "items": [{"price": 10}]}`,
		"bad rest id":      `{"restaurant_id": "abc", "items": [{"price": 10}]}`,
		"no price, total":  `{"restaurant_id": "` + rest + `", "items": [{"name": "x"}]}`,
		"zero total":       `{"restaurant_id": "` + rest + `", "items": [{"name": "x"}], "total": 0}`,
		"bad quantity":     `{"restaurant_id": "` + rest + `", "items": [{"price": 10, "quantity": 0}]}`,
		"bad dropoff":      `{"restaurant_id": "` + rest + `", "items": [{"price": 10}], "dropoff": {"lat": 100, "lng": 0}}`,
		"wrong field type": `{"restaurant_id": "` + rest + `", "items": "dosa"}`,
	} {
		if code, b := e.do("POST", "/api/orders", cust, "k-"+name, body); code != 400 {
			t.Errorf("%s: %d %v, want 400", name, code, b)
		}
	}
	if code, _ := e.do("POST", "/api/orders", restTok, "k", `{}`); code != 403 {
		t.Errorf("restaurant creating an order: %d, want 403", code)
	}
}

func TestLifecycle(t *testing.T) {
	e := setup(t)
	custID, cust := e.actor(auth.Customer)
	_, other := e.actor(auth.Customer)
	rest, restTok := e.actor(auth.Restaurant)
	_, otherRest := e.actor(auth.Restaurant)
	riderID, rider := e.actor(auth.Rider)
	_, otherRider := e.actor(auth.Rider)
	id := e.place(cust, rest, "life-"+custID)

	if code, _ := e.do("GET", "/api/orders/"+id, other, "", ""); code != 404 {
		t.Errorf("another customer can see the order: %d", code)
	}
	if code, _ := e.do("GET", "/api/orders/"+id, otherRest, "", ""); code != 404 {
		t.Errorf("another restaurant can see the order: %d", code)
	}
	if code, b := e.do("GET", "/api/orders/"+id, cust, "", ""); code != 200 || b["id"] != id {
		t.Errorf("owner get: %d %v", code, b)
	}

	if code, b := e.status(id, restTok, "ACCEPTED"); code != 409 || errCode(b) != "PAYMENT_PENDING" {
		t.Fatalf("accept before payment: %d %v", code, b)
	}
	e.exec(`UPDATE orders SET payment_status = 'PAID', paid_at = now() WHERE id = $1`, id)
	if code, _ := e.status(id, cust, "ACCEPTED"); code != 403 {
		t.Errorf("customer accepting: %d, want 403", code)
	}
	if code, _ := e.status(id, restTok, "READY"); code != 409 {
		t.Errorf("skip to READY: %d, want 409", code)
	}
	if code, b := e.status(id, restTok, "accepted"); code != 200 || b["status"] != "ACCEPTED" || b["accepted_at"] == nil {
		t.Fatalf("accept: %d %v", code, b)
	}
	if code, b := e.status(id, restTok, "READY"); code != 200 || b["status"] != "READY" {
		t.Fatalf("ready: %d %v", code, b)
	}
	if code, b := e.status(id, cust, "CANCELLED"); code != 409 {
		t.Errorf("customer cancelling a READY order: %d %v, want 409", code, b)
	}

	// Dispatch isn't built yet: assign the rider by hand, as an accepted offer would.
	if code, _ := e.status(id, rider, "PICKED_UP"); code != 404 {
		t.Errorf("unassigned rider picking up: %d, want 404", code)
	}
	e.exec(`UPDATE orders SET rider_id = $2, assigned_at = now() WHERE id = $1`, id, riderID)
	e.exec(`UPDATE riders SET active_load = 1 WHERE id = $1`, riderID)
	if code, _ := e.status(id, otherRider, "PICKED_UP"); code != 404 {
		t.Errorf("other rider picking up: %d, want 404", code)
	}
	if code, _ := e.status(id, rider, "PICKED_UP"); code != 200 {
		t.Fatalf("pick up: %d", code)
	}
	if code, b := e.status(id, rider, "DELIVERED"); code != 200 || b["status"] != "DELIVERED" {
		t.Fatalf("deliver: %d %v", code, b)
	}
	if code, _ := e.status(id, restTok, "CANCELLED"); code != 409 {
		t.Errorf("cancel after delivery: %d, want 409", code)
	}

	var load, events int
	_ = e.db.QueryRow(context.Background(), `SELECT active_load FROM riders WHERE id = $1`, riderID).Scan(&load)
	_ = e.db.QueryRow(context.Background(), `SELECT count(*) FROM order_events WHERE order_id = $1`, id).Scan(&events)
	if load != 0 {
		t.Errorf("rider load after delivery = %d, want 0", load)
	}
	if events != 5 { // placed, accepted, ready, picked up, delivered
		t.Errorf("order_events = %d, want 5", events)
	}
}

func TestCancelFreesRiderAndOffers(t *testing.T) {
	e := setup(t)
	custID, cust := e.actor(auth.Customer)
	rest, restTok := e.actor(auth.Restaurant)
	riderID, _ := e.actor(auth.Rider)
	id := e.place(cust, rest, "cancel-"+custID)
	e.exec(`UPDATE orders SET status = 'READY', payment_status = 'PAID', rider_id = $2 WHERE id = $1`, id, riderID)
	e.exec(`UPDATE riders SET active_load = 1 WHERE id = $1`, riderID)
	e.exec(`INSERT INTO dispatch_offers (order_id, rider_id, distance_m, expires_at) VALUES ($1, $2, 100, now() + interval '30 seconds')`, id, riderID)

	code, b := e.do("POST", "/api/orders/"+id+"/status", restTok, "", `{"status": "CANCELLED", "reason": "out of stock"}`)
	if code != 200 || b["status"] != "CANCELLED" || b["cancel_reason"] != "out of stock" {
		t.Fatalf("cancel: %d %v", code, b)
	}
	var load, pending int
	_ = e.db.QueryRow(context.Background(), `SELECT active_load FROM riders WHERE id = $1`, riderID).Scan(&load)
	_ = e.db.QueryRow(context.Background(), `SELECT count(*) FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING'`, id).Scan(&pending)
	if load != 0 || pending != 0 {
		t.Errorf("after cancel: rider load %d, pending offers %d; want 0, 0", load, pending)
	}
}

func TestRacingTransitionsOnlyOneWins(t *testing.T) {
	e := setup(t)
	custID, cust := e.actor(auth.Customer)
	rest, restTok := e.actor(auth.Restaurant)
	id := e.place(cust, rest, "race-"+custID)
	e.exec(`UPDATE orders SET payment_status = 'PAID' WHERE id = $1`, id)

	// The restaurant accepts while the customer cancels, 10 times each.
	var mu sync.Mutex
	wins := map[string]int{}
	var wg sync.WaitGroup
	for i := range 20 {
		tok, to := restTok, "ACCEPTED"
		if i%2 == 1 {
			tok, to = cust, "CANCELLED"
		}
		wg.Go(func() {
			if code, _ := e.status(id, tok, to); code == 200 {
				mu.Lock()
				wins[to]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	// Either one accept wins (and then possibly one cancel from ACCEPTED), or one cancel wins first.
	if wins["ACCEPTED"] > 1 || wins["CANCELLED"] > 1 || wins["ACCEPTED"]+wins["CANCELLED"] == 0 {
		t.Fatalf("wins = %v", wins)
	}
	var events int
	_ = e.db.QueryRow(context.Background(), `SELECT count(*) FROM order_events WHERE order_id = $1`, id).Scan(&events)
	if events != 1+wins["ACCEPTED"]+wins["CANCELLED"] {
		t.Errorf("order_events = %d, wins = %v", events, wins)
	}
}
