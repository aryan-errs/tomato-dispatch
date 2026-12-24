package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const secret = "test-secret-0123456789abcdef0123456789"

func TestVerify(t *testing.T) {
	a := New(secret, time.Hour)
	good, _ := a.Issue("u1", Rider)
	expired, _ := New(secret, -time.Minute).Issue("u1", Rider)
	otherKey, _ := New("another-secret-0123456789abcdef01234", time.Hour).Issue("u1", Rider)
	badRole, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, claims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: "u1", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))},
		Role:             "superuser",
	}).SignedString([]byte(secret))
	none, _ := jwt.NewWithClaims(jwt.SigningMethodNone, claims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: "u1", ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))},
		Role:             Admin,
	}).SignedString(jwt.UnsafeAllowNoneSignatureType)

	if p, err := a.Verify(good); err != nil || p != (Principal{ID: "u1", Role: Rider}) {
		t.Fatalf("good token: %+v, %v", p, err)
	}
	for name, tok := range map[string]string{"expired": expired, "other key": otherKey, "bad role": badRole, "alg none": none, "garbage": "x.y.z", "empty": ""} {
		if _, err := a.Verify(tok); err == nil {
			t.Errorf("%s: accepted, want rejected", name)
		}
	}
}

func TestMiddlewareAndRequire(t *testing.T) {
	a := New(secret, time.Hour)
	h := a.Middleware(Require(Customer)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(FromContext(r.Context()).ID))
	})))
	customer, _ := a.Issue("c1", Customer)
	rider, _ := a.Issue("r1", Rider)

	cases := []struct {
		name, header, query string
		want                int
	}{
		{"no token", "", "", 401},
		{"bad token", "Bearer nope", "", 401},
		{"wrong role", "Bearer " + rider, "", 403},
		{"header", "Bearer " + customer, "", 200},
		{"query token for SSE", "", "?token=" + customer, 200},
	}
	for _, c := range cases {
		req := httptest.NewRequest("GET", "/"+c.query, nil)
		if c.header != "" {
			req.Header.Set("Authorization", c.header)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != c.want {
			t.Errorf("%s: got %d, want %d (%s)", c.name, rec.Code, c.want, rec.Body)
		}
	}
}
