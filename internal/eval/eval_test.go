package eval

import (
	"context"
	"encoding/json"
	"math"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/platform"
	"github.com/aryan-errs/tomato-dispatch/migrations"
)

func testDB(t *testing.T) *pgxpool.Pool {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		url = "postgres://localhost:5432/tomato_test?sslmode=disable"
	}
	ctx := context.Background()
	db, err := platform.NewPostgres(ctx, url)
	if err != nil {
		t.Skipf("no test database (%v); run make db-create", err)
	}
	t.Cleanup(db.Close)
	if err := platform.Migrate(ctx, db, migrations.FS); err != nil {
		t.Fatal(err)
	}
	return db
}

func post(t *testing.T, db *pgxpool.Pool, a *auth.Auth, body string) (int, string) {
	rec := httptest.NewRecorder()
	Handler(db, a).ServeHTTP(rec, httptest.NewRequest("POST", "/api/eval/actors", strings.NewReader(body)))
	return rec.Code, rec.Body.String()
}

func TestCreateActors(t *testing.T) {
	db := testDB(t)
	a := auth.New("test-secret-0123456789abcdef0123456789", time.Hour)

	code, body := post(t, db, a, `{"riders": 3, "restaurants": 2, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}, "rider_capacity": 2}`)
	if code != 200 {
		t.Fatalf("status %d: %s", code, body)
	}
	var res response
	if err := json.Unmarshal([]byte(body), &res); err != nil {
		t.Fatal(err)
	}
	if len(res.Riders) != 3 || len(res.Restaurants) != 2 || len(res.Customers) != 1 {
		t.Fatalf("wrong counts: %s", body)
	}

	check := func(actors []actor, role auth.Role) {
		for _, ac := range actors {
			p, err := a.Verify(ac.Token)
			if err != nil || p.ID != ac.ID || p.Role != role {
				t.Errorf("%s token for %s: %+v, %v", role, ac.ID, p, err)
			}
		}
	}
	check(res.Riders, auth.Rider)
	check(res.Restaurants, auth.Restaurant)
	check(res.Customers, auth.Customer)

	for _, r := range res.Riders {
		var capacity, load int
		if err := db.QueryRow(context.Background(), `SELECT capacity, active_load FROM riders WHERE id = $1`, r.ID).Scan(&capacity, &load); err != nil {
			t.Fatal(err)
		}
		if r.Capacity != 2 || capacity != 2 || load != 0 {
			t.Errorf("rider %s: response capacity %d, db capacity %d, load %d", r.ID, r.Capacity, capacity, load)
		}
	}
	for _, r := range res.Restaurants {
		var lat, lng float64
		if err := db.QueryRow(context.Background(), `SELECT lat, lng FROM restaurants WHERE id = $1`, r.ID).Scan(&lat, &lng); err != nil {
			t.Fatal(err)
		}
		if math.Abs(lat-12.97) > 0.03 || math.Abs(lng-77.59) > 0.03 {
			t.Errorf("restaurant %s at %f,%f is not near the requested point", r.ID, lat, lng)
		}
	}
	// Only riders carry capacity in the JSON.
	if strings.Contains(body[strings.Index(body, `"restaurants"`):], "capacity") {
		t.Errorf("capacity leaked into restaurants/customers: %s", body)
	}
}

func TestCreateActorsValidation(t *testing.T) {
	db := testDB(t)
	a := auth.New("test-secret-0123456789abcdef0123456789", time.Hour)
	for name, body := range map[string]string{
		"missing near":   `{"riders": 1}`,
		"bad lat":        `{"riders": 1, "near": {"lat": 91, "lng": 0}}`,
		"negative count": `{"riders": -1, "near": {"lat": 0, "lng": 0}}`,
		"too many":       `{"customers": 1001, "near": {"lat": 0, "lng": 0}}`,
		"bad capacity":   `{"riders": 1, "near": {"lat": 0, "lng": 0}, "rider_capacity": 0}`,
		"unknown field":  `{"drivers": 1, "near": {"lat": 0, "lng": 0}}`,
		"not json":       `riders=1`,
	} {
		code, resp := post(t, db, a, body)
		if code != 400 || !strings.Contains(resp, `"error"`) {
			t.Errorf("%s: got %d %s, want 400 with error body", name, code, resp)
		}
	}
}
