package riders

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/testdb"
)

func newRider(t *testing.T, db *pgxpool.Pool) string {
	var id string
	err := db.QueryRow(context.Background(), `WITH u AS (INSERT INTO users (role, name) VALUES ('rider', 't') RETURNING id)
		INSERT INTO riders (id) SELECT id FROM u RETURNING id::text`).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func online(t *testing.T, db *pgxpool.Pool, id string) bool {
	var on bool
	_ = db.QueryRow(context.Background(), `SELECT online FROM riders WHERE id = $1`, id).Scan(&on)
	return on
}

func TestPingNearAndSweep(t *testing.T) {
	ctx := context.Background()
	db, rdb := testdb.Open(t), testdb.Redis(t, 15)
	s := NewStore(rdb, db, time.Minute)
	clock := time.Now()
	s.now = func() time.Time { return clock }

	near, far, stale := newRider(t, db), newRider(t, db), newRider(t, db)
	must := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	// stale pinged 2 minutes ago, 300 m away.
	s.now = func() time.Time { return clock.Add(-2 * time.Minute) }
	must(s.Ping(ctx, stale, 12.9727, 77.5900))
	s.now = func() time.Time { return clock }
	must(s.Ping(ctx, near, 12.9710, 77.5900)) // ~110 m
	must(s.Ping(ctx, far, 13.0700, 77.5900))  // ~11 km
	if !online(t, db, near) {
		t.Error("first ping should mark the rider online")
	}

	got, err := s.Near(ctx, 12.97, 77.59, 2000, 10)
	must(err)
	if len(got) != 1 || got[0].ID != near || got[0].DistanceM < 80 || got[0].DistanceM > 140 {
		t.Fatalf("Near = %+v, want only the near rider ~110 m away", got)
	}

	swept, err := s.Sweep(ctx)
	must(err)
	if len(swept) != 1 || swept[0] != stale {
		t.Fatalf("swept %v, want only the stale rider", swept)
	}
	if online(t, db, stale) {
		t.Error("swept rider still online in Postgres")
	}
	if _, _, ok, _ := s.Position(ctx, stale); ok {
		t.Error("swept rider still has a position")
	}
	if lat, _, ok, _ := s.Position(ctx, near); !ok || lat < 12.97 || lat > 12.972 {
		t.Errorf("Position(near) = %v, %v", lat, ok)
	}

	must(s.Ping(ctx, stale, 12.9727, 77.5900))
	if !online(t, db, stale) {
		t.Error("a rider pinging again should come back online")
	}
}

func TestLocationHandler(t *testing.T) {
	db, rdb := testdb.Open(t), testdb.Redis(t, 15)
	s := NewStore(rdb, db, time.Minute)
	a := auth.New("test-secret-0123456789abcdef0123456789", time.Hour)
	r := chi.NewRouter()
	r.With(a.Middleware).Route("/api/riders/{id}", func(r chi.Router) {
		r.Use(Self)
		r.Post("/location", s.Location())
	})
	me, other := newRider(t, db), newRider(t, db)
	tok, _ := a.Issue(me, auth.Rider)
	cust, _ := a.Issue(me, auth.Customer)

	post := func(id, token, body string) int {
		req := httptest.NewRequest("POST", "/api/riders/"+id+"/location", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec.Code
	}
	if c := post(me, tok, `{"lat": 12.97, "lng": 77.59, "heading": 90}`); c != 200 {
		t.Errorf("own ping: %d", c)
	}
	if c := post(other, tok, `{"lat": 12.97, "lng": 77.59}`); c != 403 {
		t.Errorf("pinging as another rider: %d, want 403", c)
	}
	if c := post(me, cust, `{"lat": 12.97, "lng": 77.59}`); c != 403 {
		t.Errorf("customer token: %d, want 403", c)
	}
	for _, body := range []string{`{"lat": 12.97}`, `{"lat": 95, "lng": 0}`, `{"lat": 0, "lng": 181}`, `nope`} {
		if c := post(me, tok, body); c != 400 {
			t.Errorf("%s: %d, want 400", body, c)
		}
	}
}
