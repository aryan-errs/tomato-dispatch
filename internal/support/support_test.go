package support

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/orders"
	"github.com/aryan-errs/tomato-dispatch/internal/riders"
	"github.com/aryan-errs/tomato-dispatch/internal/testdb"
)

func TestClassify(t *testing.T) {
	now := time.Now()
	ago := func(m int) *time.Time { t := now.Add(-time.Duration(m) * time.Minute); return &t }
	rider := "r"
	base := orders.Order{Pickup: orders.Point{Lat: 12.97, Lng: 77.59}, Dropoff: orders.Point{Lat: 12.99, Lng: 77.59}}
	cases := []struct {
		name string
		edit func(o *orders.Order)
		want string
	}{
		{"unpaid 10 min", func(o *orders.Order) { o.Status, o.PaymentStatus, o.CreatedAt = orders.Placed, "PENDING", *ago(10) }, "PAYMENT_PENDING"},
		{"unpaid 2 min", func(o *orders.Order) { o.Status, o.PaymentStatus, o.CreatedAt = orders.Placed, "PENDING", *ago(2) }, ""},
		{"paid, not accepted", func(o *orders.Order) { o.Status, o.PaymentStatus, o.PaidAt = orders.Placed, "PAID", ago(8) }, "RESTAURANT_SLOW_TO_ACCEPT"},
		{"kitchen 25 min", func(o *orders.Order) { o.Status, o.AcceptedAt = orders.Accepted, ago(25) }, "KITCHEN_SLOW"},
		{"kitchen 10 min", func(o *orders.Order) { o.Status, o.AcceptedAt = orders.Accepted, ago(10) }, ""},
		{"ready, no rider", func(o *orders.Order) { o.Status, o.ReadyAt = orders.Ready, ago(6) }, "NO_RIDER_AVAILABLE"},
		{"assigned, no pickup", func(o *orders.Order) { o.Status, o.RiderID, o.AssignedAt = orders.Ready, &rider, ago(20) }, "RIDER_SLOW_TO_PICKUP"},
		{"long ride", func(o *orders.Order) { o.Status, o.PickedUpAt = orders.PickedUp, ago(30) }, "RIDER_DELAYED_IN_TRANSIT"},
		{"normal ride", func(o *orders.Order) { o.Status, o.PickedUpAt = orders.PickedUp, ago(5) }, ""},
		{"delivered", func(o *orders.Order) { o.Status, o.CreatedAt = orders.Delivered, *ago(120) }, ""},
	}
	for _, c := range cases {
		o := base
		c.edit(&o)
		got := ""
		if r := Classify(&o, 2, now); len(r) > 0 {
			got = r[0].Code
		}
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

type fixture struct {
	db          *pgxpool.Pool
	s           *Service
	a           *auth.Auth
	cust, other auth.Principal
	active      string // READY for 10 min, no rider, 2 expired offers
	done        string // delivered
}

func setup(t *testing.T, apiKey string) *fixture {
	ctx := context.Background()
	db, rdb := testdb.Open(t), testdb.Redis(t, 12)
	f := &fixture{db: db, s: New(db, riders.NewStore(rdb, db, time.Minute), apiKey, "claude-opus-5-5"),
		a: auth.New("test-secret-0123456789abcdef0123456789", time.Hour)}
	var custID, otherID, restID, riderID string
	must := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	must(db.QueryRow(ctx, `INSERT INTO users (role, name) VALUES ('customer', 't') RETURNING id::text`).Scan(&custID))
	must(db.QueryRow(ctx, `INSERT INTO users (role, name) VALUES ('customer', 't') RETURNING id::text`).Scan(&otherID))
	must(db.QueryRow(ctx, `WITH u AS (INSERT INTO users (role, name) VALUES ('restaurant', 't') RETURNING id)
		INSERT INTO restaurants (id, lat, lng) SELECT id, 12.97, 77.59 FROM u RETURNING id::text`).Scan(&restID))
	must(db.QueryRow(ctx, `WITH u AS (INSERT INTO users (role, name) VALUES ('rider', 't') RETURNING id)
		INSERT INTO riders (id) SELECT id FROM u RETURNING id::text`).Scan(&riderID))
	must(db.QueryRow(ctx, `INSERT INTO orders (customer_id, restaurant_id, items, total, dropoff_lat, dropoff_lng, status, payment_status, created_at, delivered_at)
		VALUES ($1, $2, '[]', 100, 12.98, 77.6, 'DELIVERED', 'PAID', now() - interval '1 hour', now() - interval '20 minutes') RETURNING id::text`, custID, restID).Scan(&f.done))
	must(db.QueryRow(ctx, `INSERT INTO orders (customer_id, restaurant_id, items, total, dropoff_lat, dropoff_lng, status, payment_status, created_at, paid_at, accepted_at, ready_at)
		VALUES ($1, $2, '[]', 100, 12.98, 77.6, 'READY', 'PAID', now() - interval '40 minutes', now() - interval '39 minutes', now() - interval '38 minutes', now() - interval '10 minutes')
		RETURNING id::text`, custID, restID).Scan(&f.active))
	_, err := db.Exec(ctx, `INSERT INTO dispatch_offers (order_id, rider_id, distance_m, status, expires_at)
		VALUES ($1, $2, 500, 'EXPIRED', now() - interval '8 minutes'), ($1, $2, 500, 'EXPIRED', now() - interval '4 minutes')`, f.active, riderID)
	must(err)
	f.cust = auth.Principal{ID: custID, Role: auth.Customer}
	f.other = auth.Principal{ID: otherID, Role: auth.Customer}
	return f
}

func (f *fixture) ask(t *testing.T, p auth.Principal, body string) (int, askResponse) {
	r := chi.NewRouter()
	r.With(f.a.Middleware).Post("/api/support/ask", f.s.Ask())
	tok, _ := f.a.Issue(p.ID, p.Role)
	req := httptest.NewRequest("POST", "/api/support/ask", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	var res askResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &res)
	return rec.Code, res
}

func TestToolsEnforceOwnership(t *testing.T) {
	f := setup(t, "")
	ctx := context.Background()
	if _, err := f.s.runTool(ctx, f.other, "get_order", []byte(`{"order_id": "`+f.active+`"}`)); err != errOrderGone {
		t.Errorf("another customer's get_order: %v, want ORDER_NOT_FOUND", err)
	}
	if _, err := f.s.runTool(ctx, f.other, "get_order_timeline", []byte(`{"order_id": "`+f.active+`"}`)); err != errOrderGone {
		t.Errorf("another customer's timeline: %v, want ORDER_NOT_FOUND", err)
	}
	out, err := f.s.runTool(ctx, f.other, "list_recent_orders", []byte(`{}`))
	if err != nil || len(out.([]recent)) != 0 {
		t.Errorf("another customer's recent orders: %v %v", out, err)
	}
	got, err := f.s.runTool(ctx, f.cust, "get_order", []byte(`{"order_id": "`+f.active+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	facts := got.(*Facts)
	if facts.Status != "READY" || !facts.Delayed || facts.DelayReasons[0].Code != "NO_RIDER_AVAILABLE" ||
		!strings.Contains(facts.DelayReasons[0].Detail, "2 rider offers expired") || facts.ETAMinutes == nil {
		t.Errorf("facts = %+v", facts)
	}
}

func TestAskFromTemplate(t *testing.T) {
	f := setup(t, "")
	// No order id: support picks the active order, not the delivered one.
	code, res := f.ask(t, f.cust, `{"question": "Why is my order so late?"}`)
	if code != 200 || res.Source != "template" || res.Order == nil || res.Order.OrderID != f.active || res.Order.Status != "READY" {
		t.Fatalf("ask: %d %+v", code, res)
	}
	if !strings.Contains(res.Answer, "running late") || !strings.Contains(res.Answer, "no rider") {
		t.Errorf("answer doesn't explain the delay: %q", res.Answer)
	}
	if !strings.HasPrefix(res.Answer, "Your food is ready and we're assigning a rider.") || strings.Contains(res.Answer, "PM") || strings.Contains(res.Answer, "AM") {
		t.Errorf("answer should open with a plain status sentence and give no server clock time: %q", res.Answer)
	}
	code, res = f.ask(t, f.cust, `{"question": "where is it?", "order_id": "`+f.done+`"}`)
	if code != 200 || res.Answer != "Your order has been delivered." {
		t.Errorf("delivered: %d %q", code, res.Answer)
	}
	if code, _ := f.ask(t, f.other, `{"question": "where is it?", "order_id": "`+f.active+`"}`); code != 404 {
		t.Errorf("other customer's order: %d, want 404", code)
	}
	if code, _ := f.ask(t, f.cust, `{"question": ""}`); code != 400 {
		t.Errorf("empty question: %d, want 400", code)
	}
}

func TestDelaysEndpoint(t *testing.T) {
	f := setup(t, "")
	var adminID string
	if err := f.db.QueryRow(context.Background(), `INSERT INTO users (role, name) VALUES ('admin', 't') RETURNING id::text`).Scan(&adminID); err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	r.With(f.a.Middleware).Get("/api/admin/delays", f.s.Delays())
	tok, _ := f.a.Issue(adminID, auth.Admin)
	req := httptest.NewRequest("GET", "/api/admin/delays", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	var res struct {
		Delayed []struct {
			OrderID string `json:"order_id"`
			Reasons []Reason
		}
		Counts map[string]int
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &res)
	found := slices.ContainsFunc(res.Delayed, func(d struct {
		OrderID string `json:"order_id"`
		Reasons []Reason
	}) bool {
		return d.OrderID == f.active && d.Reasons[0].Code == "NO_RIDER_AVAILABLE"
	})
	if rec.Code != 200 || !found || res.Counts["NO_RIDER_AVAILABLE"] < 1 {
		t.Fatalf("delays: %d %s", rec.Code, rec.Body)
	}
}

// Runs against the real API only when ANTHROPIC_API_KEY is set (it costs a few cents).
func TestAskClaudeLive(t *testing.T) {
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		t.Skip("ANTHROPIC_API_KEY not set")
	}
	f := setup(t, key)
	code, res := f.ask(t, f.cust, `{"question": "Why is my order late?"}`)
	if code != 200 || res.Source != "claude" || !slices.Contains(res.ToolsUsed, "get_order") {
		t.Fatalf("ask: %d %+v", code, res)
	}
	t.Logf("answer: %s (tools %v)", res.Answer, res.ToolsUsed)
	lower := strings.ToLower(res.Answer)
	if strings.Contains(lower, "delivered") || strings.Contains(lower, "on the way to you") {
		t.Errorf("answer invents a status: %q", res.Answer)
	}
}
