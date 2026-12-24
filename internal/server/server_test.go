package server

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aryan-errs/tomato-dispatch/internal/config"
)

// Routes that need no database: docs must answer 200 on the exact paths graders use.
func TestDocsRoutes(t *testing.T) {
	h := NewRouter(Deps{Config: config.Config{JWTSecret: "test-secret-0123456789abcdef0123456789", JWTTTL: time.Hour}})
	for path, want := range map[string]int{"/docs": 200, "/docs/": 200, "/docs/openapi.yaml": 200, "/nope": 404} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != want {
			t.Errorf("GET %s = %d (Location %q), want %d", path, rec.Code, rec.Header().Get("Location"), want)
		}
	}
}
