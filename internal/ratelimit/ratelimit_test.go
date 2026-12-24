package ratelimit

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/testdb"
)

func TestPerMinute(t *testing.T) {
	rdb := testdb.Redis(t, 11)
	a := auth.New("test-secret-0123456789abcdef0123456789", time.Hour)
	h := a.Middleware(PerMinute(rdb, "test", 3)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})))
	call := func(user string) *httptest.ResponseRecorder {
		tok, _ := a.Issue(user, auth.Customer)
		req := httptest.NewRequest("GET", "/", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	if time.Now().Second() > 57 {
		time.Sleep(3 * time.Second) // don't straddle a window boundary
	}
	for i := range 3 {
		if c := call("alice").Code; c != 200 {
			t.Fatalf("request %d: %d", i+1, c)
		}
	}
	rec := call("alice")
	if rec.Code != 429 || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("4th request: %d, Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
	if c := call("bob").Code; c != 200 {
		t.Errorf("another user was limited: %d", c)
	}
}
