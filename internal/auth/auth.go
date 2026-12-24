// Package auth issues and checks JWTs, and guards routes by role.
package auth

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/aryan-errs/tomato-dispatch/internal/httpx"
)

type Role string

const (
	Customer   Role = "customer"
	Restaurant Role = "restaurant"
	Rider      Role = "rider"
	Admin      Role = "admin"
)

// Principal is the authenticated caller.
type Principal struct {
	ID   string
	Role Role
}

type claims struct {
	jwt.RegisteredClaims
	Role Role `json:"role"`
}

type Auth struct {
	secret []byte
	ttl    time.Duration
}

func New(secret string, ttl time.Duration) *Auth {
	return &Auth{secret: []byte(secret), ttl: ttl}
}

func (a *Auth) Issue(id string, role Role) (string, error) {
	now := time.Now()
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   id,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(a.ttl)),
		},
		Role: role,
	}).SignedString(a.secret)
}

func (a *Auth) Verify(token string) (Principal, error) {
	var c claims
	_, err := jwt.ParseWithClaims(token, &c, func(*jwt.Token) (any, error) { return a.secret, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), // blocks alg=none and algorithm swaps
		jwt.WithExpirationRequired())
	if err != nil {
		return Principal{}, err
	}
	switch c.Role {
	case Customer, Restaurant, Rider, Admin:
	default:
		return Principal{}, errors.New("unknown role")
	}
	if c.Subject == "" {
		return Principal{}, errors.New("missing subject")
	}
	return Principal{ID: c.Subject, Role: c.Role}, nil
}

type ctxKey struct{}

// FromContext returns the caller set by Middleware. Only call it on authenticated routes.
func FromContext(ctx context.Context) Principal {
	p, _ := ctx.Value(ctxKey{}).(Principal)
	return p
}

// Middleware requires a valid bearer token, from the Authorization header or, for SSE, ?token=.
func (a *Auth) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			token = r.URL.Query().Get("token") // browsers' EventSource can't send headers
		}
		p, err := a.Verify(token)
		if err != nil {
			httpx.WriteError(w, r, httpx.ErrUnauthorized)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, p)))
	})
}

// Require allows only the given roles. Use after Middleware.
func Require(roles ...Role) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !slices.Contains(roles, FromContext(r.Context()).Role) {
				httpx.WriteError(w, r, httpx.ErrForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
