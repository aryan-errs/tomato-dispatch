package tracking

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/orders"
	"github.com/aryan-errs/tomato-dispatch/internal/riders"
	"github.com/aryan-errs/tomato-dispatch/internal/testdb"
)

func TestETA(t *testing.T) {
	now := time.Now()
	o := &orders.Order{Pickup: orders.Point{Lat: 12.97, Lng: 77.59}, Dropoff: orders.Point{Lat: 12.99, Lng: 77.59}} // ~2.2 km
	leg := Travel(o.Pickup, o.Dropoff)
	if leg < 8*time.Minute || leg > 10*time.Minute {
		t.Fatalf("2.2 km leg = %v, want ~8.6 min", leg)
	}
	near := &orders.Point{Lat: 12.985, Lng: 77.59}

	o.Status = orders.PickedUp
	if got := *ETA(o, near, now); got >= leg || got <= 0 {
		t.Errorf("picked up, rider halfway: %v, want less than the full leg %v", got, leg)
	}
	o.Status = orders.Ready
	far := &orders.Point{Lat: 12.95, Lng: 77.59}
	if *ETA(o, far, now) <= *ETA(o, &o.Pickup, now) {
		t.Error("a rider further from the restaurant should mean a later ETA")
	}
	accepted := now.Add(-10 * time.Minute)
	o.Status, o.AcceptedAt = orders.Accepted, &accepted
	if got, want := *ETA(o, nil, now), (5*time.Minute + assignAllowance + leg).Round(time.Second); got != want {
		t.Errorf("accepted 10 min ago: %v, want %v (5 min prep left)", got, want)
	}
	o.Status = orders.Delivered
	if ETA(o, near, now) != nil {
		t.Error("delivered orders have no ETA")
	}
}

type sse struct {
	event string
	data  Update
}

func TestTrackStream(t *testing.T) {
	ctx := context.Background()
	db, rdb := testdb.Open(t), testdb.Redis(t, 13)
	rs := riders.NewStore(rdb, db, time.Minute)
	a := auth.New("test-secret-0123456789abcdef0123456789", time.Hour)
	r := chi.NewRouter()
	r.With(a.Middleware).Get("/api/orders/{id}/track", Handler(db, rdb, rs))
	srv := httptest.NewServer(r)
	defer srv.Close()

	var orderID, custID, riderID string
	if err := db.QueryRow(ctx, `
		WITH c AS (INSERT INTO users (role, name) VALUES ('customer', 't') RETURNING id),
		     ru AS (INSERT INTO users (role, name) VALUES ('restaurant', 't') RETURNING id),
		     r AS (INSERT INTO restaurants (id, lat, lng) SELECT id, 12.97, 77.59 FROM ru RETURNING id)
		INSERT INTO orders (customer_id, restaurant_id, items, total, dropoff_lat, dropoff_lng, status, payment_status)
		SELECT c.id, r.id, '[]', 100, 12.99, 77.59, 'ACCEPTED', 'PAID' FROM c, r RETURNING id::text, customer_id::text`).Scan(&orderID, &custID); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `WITH u AS (INSERT INTO users (role, name) VALUES ('rider', 't') RETURNING id)
		INSERT INTO riders (id) SELECT id FROM u RETURNING id::text`).Scan(&riderID); err != nil {
		t.Fatal(err)
	}

	other, _ := a.Issue(riderID, auth.Rider)
	if res, _ := http.Get(srv.URL + "/api/orders/" + orderID + "/track?token=" + other); res.StatusCode != 404 {
		t.Fatalf("unrelated rider could track: %d", res.StatusCode)
	}

	tok, _ := a.Issue(custID, auth.Customer)
	res, err := http.Get(srv.URL + "/api/orders/" + orderID + "/track?token=" + tok) // the EventSource way
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if ct := res.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %q", ct)
	}
	events := make(chan sse, 20)
	go func() {
		sc := bufio.NewScanner(res.Body)
		var ev sse
		for sc.Scan() {
			line := sc.Text()
			switch {
			case strings.HasPrefix(line, "event: "):
				ev.event = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				_ = json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev.data)
			case line == "" && ev.event != "":
				events <- ev
				ev = sse{}
			}
		}
		close(events)
	}()
	next := func(want string) Update {
		t.Helper()
		select {
		case ev, ok := <-events:
			if !ok || ev.event != want {
				t.Fatalf("got event %q (open=%v), want %q", ev.event, ok, want)
			}
			return ev.data
		case <-time.After(3 * time.Second):
			t.Fatalf("no %q event", want)
		}
		return Update{}
	}
	exec := func(sql string, args ...any) {
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}

	snap := next("snapshot")
	if snap.Status != "ACCEPTED" || snap.ETASeconds == nil || snap.RiderLocation != nil {
		t.Fatalf("snapshot = %+v", snap)
	}

	// Rider assigned (what accept does), then their pings stream through with a moving ETA.
	if err := rs.Ping(ctx, riderID, 12.96, 77.59); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE orders SET status = 'READY', rider_id = $2 WHERE id = $1`, orderID, riderID)
	if err := Notify(ctx, rdb, orderID); err != nil {
		t.Fatal(err)
	}
	st := next("status")
	if st.Status != "READY" || st.RiderID == nil || *st.RiderID != riderID || st.RiderLocation == nil {
		t.Fatalf("status = %+v", st)
	}
	_ = rs.Ping(ctx, riderID, 12.968, 77.59)
	loc := next("location")
	if loc.RiderLocation == nil || loc.RiderLocation.Lat != 12.968 || *loc.ETASeconds >= *st.ETASeconds {
		t.Fatalf("location = %+v; ETA should drop as the rider nears the restaurant (was %d)", loc, *st.ETASeconds)
	}

	exec(`UPDATE orders SET status = 'DELIVERED' WHERE id = $1`, orderID)
	_ = Notify(ctx, rdb, orderID)
	if done := next("status"); done.Status != "DELIVERED" || done.ETASeconds != nil {
		t.Fatalf("final = %+v", done)
	}
	select {
	case _, ok := <-events:
		if ok {
			t.Fatal("stream kept going after delivery")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not close after delivery")
	}
}
