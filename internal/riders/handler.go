package riders

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/httpx"
)

// Self allows only the rider named in the {id} path segment. Use after auth.Middleware.
func Self(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		me := auth.FromContext(r.Context())
		if me.Role != auth.Rider || me.ID != chi.URLParam(r, "id") {
			httpx.WriteError(w, r, httpx.ErrForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type locationRequest struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
}

// Location serves POST /api/riders/{id}/location.
func (s *Store) Location() http.HandlerFunc {
	return httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		var req locationRequest
		if err := httpx.DecodeLoose(w, r, &req); err != nil { // loose: clients may add heading, speed, accuracy
			return err
		}
		v := httpx.ValidationError{}
		if req.Lat == nil || *req.Lat < -85.05 || *req.Lat > 85.05 { // Redis GEO's latitude limit
			v.Add("lat", "required, between -85.05 and 85.05")
		}
		if req.Lng == nil || *req.Lng < -180 || *req.Lng > 180 {
			v.Add("lng", "required, between -180 and 180")
		}
		if err := v.Err(); err != nil {
			return err
		}
		id := chi.URLParam(r, "id")
		if err := s.Ping(r.Context(), id, *req.Lat, *req.Lng); err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"rider_id": id, "lat": *req.Lat, "lng": *req.Lng, "online": true})
		return nil
	})
}
