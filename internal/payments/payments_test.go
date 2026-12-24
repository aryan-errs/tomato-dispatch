package payments

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/testdb"
)

const secret = "whsec_aiopen_r2_test"

func sign(t int64, body string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%d.%s", t, body)
	return "t=" + strconv.FormatInt(t, 10) + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}

func send(db *pgxpool.Pool, sig, body string) (int, map[string]any) {
	req := httptest.NewRequest("POST", "/api/payments/webhook", strings.NewReader(body))
	if sig != "" {
		req.Header.Set("X-Signature", sig)
	}
	rec := httptest.NewRecorder()
	Handler(db, secret, 5*time.Minute).ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func code(b map[string]any) any {
	if e, ok := b["error"].(map[string]any); ok {
		return e["code"]
	}
	return nil
}

// newOrder inserts a PLACED, unpaid order with total 241.50.
func newOrder(t *testing.T, db *pgxpool.Pool) string {
	var id string
	err := db.QueryRow(context.Background(), `
		WITH c AS (INSERT INTO users (role, name) VALUES ('customer', 't') RETURNING id),
		     ru AS (INSERT INTO users (role, name) VALUES ('restaurant', 't') RETURNING id),
		     r AS (INSERT INTO restaurants (id, lat, lng) SELECT id, 12.97, 77.59 FROM ru RETURNING id)
		INSERT INTO orders (customer_id, restaurant_id, items, total, dropoff_lat, dropoff_lng)
		SELECT c.id, r.id, '[]', 241.50, 12.98, 77.6 FROM c, r RETURNING id::text`).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func paymentStatus(t *testing.T, db *pgxpool.Pool, id string) string {
	var s string
	if err := db.QueryRow(context.Background(), `SELECT payment_status FROM orders WHERE id = $1`, id).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

func eventBody(orderID string, amount string) string {
	return `{"id": "evt_` + orderID + `_` + amount + `", "type": "payment.succeeded", "data": {"order_id": "` + orderID + `", "amount": ` + amount + `}}`
}

func TestWebhookPaysOnceAndRejectsReplay(t *testing.T) {
	db := testdb.Open(t)
	id := newOrder(t, db)
	body := eventBody(id, "241.5")
	sig := sign(time.Now().Unix(), body)

	if c, b := send(db, sig, body); c != 200 || b["outcome"] != "paid" {
		t.Fatalf("first delivery: %d %v", c, b)
	}
	if s := paymentStatus(t, db, id); s != "PAID" {
		t.Fatalf("payment_status = %s", s)
	}
	// The exact same request again (a replay inside the time window).
	if c, b := send(db, sig, body); c != 409 || code(b) != "DUPLICATE_EVENT" {
		t.Fatalf("replay: %d %v", c, b)
	}
	var events int
	_ = db.QueryRow(context.Background(), `SELECT count(*) FROM order_events WHERE order_id = $1 AND type = 'PAYMENT_SUCCEEDED'`, id).Scan(&events)
	if events != 1 {
		t.Errorf("PAYMENT_SUCCEEDED events = %d, want 1", events)
	}
}

func TestWebhookRejectsForgeries(t *testing.T) {
	db := testdb.Open(t)
	id := newOrder(t, db)
	body := eventBody(id, "241.50")
	now := time.Now().Unix()
	good := sign(now, body)

	cases := map[string]struct{ sig, body, code string }{
		"no header":        {"", body, "INVALID_SIGNATURE"},
		"garbage header":   {"nonsense", body, "INVALID_SIGNATURE"},
		"wrong secret":     {"t=" + strconv.FormatInt(now, 10) + ",v1=" + strings.Repeat("ab", 32), body, "INVALID_SIGNATURE"},
		"tampered body":    {good, strings.Replace(body, "241.50", "1.00", 1), "INVALID_SIGNATURE"},
		"tampered t":       {strings.Replace(good, strconv.FormatInt(now, 10), strconv.FormatInt(now+1, 10), 1), body, "INVALID_SIGNATURE"},
		"old timestamp":    {sign(now-6*60, body), body, "SIGNATURE_EXPIRED"},
		"future timestamp": {sign(now+6*60, body), body, "SIGNATURE_EXPIRED"},
	}
	for name, tc := range cases {
		if c, b := send(db, tc.sig, tc.body); c != 401 || code(b) != tc.code {
			t.Errorf("%s: %d %v, want 401 %s", name, c, b, tc.code)
		}
	}
	if s := paymentStatus(t, db, id); s != "PENDING" {
		t.Fatalf("a forged event paid the order")
	}
	// The genuine event still goes through: rejections didn't burn its id.
	if c, b := send(db, good, body); c != 200 {
		t.Fatalf("genuine event after forgeries: %d %v", c, b)
	}
}

func TestWebhookBusinessRules(t *testing.T) {
	db := testdb.Open(t)
	id := newOrder(t, db)
	now := time.Now().Unix()

	wrong := eventBody(id, "200")
	if c, b := send(db, sign(now, wrong), wrong); c != 422 || code(b) != "AMOUNT_MISMATCH" {
		t.Errorf("wrong amount: %d %v", c, b)
	}
	missing := eventBody("00000000-0000-0000-0000-000000000000", "10")
	if c, b := send(db, sign(now, missing), missing); c != 404 {
		t.Errorf("unknown order: %d %v", c, b)
	}
	other := `{"id": "evt_other_` + id + `", "type": "payment.failed", "data": {"order_id": "` + id + `"}}`
	if c, b := send(db, sign(now, other), other); c != 200 || b["outcome"] != "ignored" {
		t.Errorf("other event type: %d %v", c, b)
	}
	bad := `{"id": "", "type": "payment.succeeded", "data": {"order_id": "x", "amount": -1}}`
	if c, _ := send(db, sign(now, bad), bad); c != 400 {
		t.Errorf("invalid event: %d", c)
	}
	if s := paymentStatus(t, db, id); s != "PENDING" {
		t.Errorf("payment_status = %s, want PENDING", s)
	}
	// A second, different event for an order that's already paid changes nothing.
	ok := eventBody(id, "241.50")
	send(db, sign(now, ok), ok)
	again := strings.Replace(ok, `"evt_`, `"evt2_`, 1)
	if c, b := send(db, sign(now, again), again); c != 200 || b["outcome"] != "already_paid" {
		t.Errorf("second payment event: %d %v", c, b)
	}
}

func TestWebhookConcurrentDuplicates(t *testing.T) {
	db := testdb.Open(t)
	id := newOrder(t, db)
	body := eventBody(id, "241.50")
	sig := sign(time.Now().Unix(), body)
	var mu sync.Mutex
	codes := map[int]int{}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			c, _ := send(db, sig, body)
			mu.Lock()
			codes[c]++
			mu.Unlock()
		})
	}
	wg.Wait()
	if codes[200] != 1 || codes[409] != 19 {
		t.Fatalf("status codes = %v, want one 200 and 19 409s", codes)
	}
}

func TestVerifyAcceptsAnyV1(t *testing.T) {
	now := time.Now()
	good := sign(now.Unix(), "{}")
	header := strings.Replace(good, "v1=", "v1="+strings.Repeat("00", 32)+",v1=", 1)
	if err := verify(header, []byte("{}"), secret, time.Minute, now); err != nil {
		t.Fatalf("rotation header rejected: %v", err)
	}
}
