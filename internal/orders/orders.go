// Package orders serves the order API: idempotent creation, reads with ownership checks,
// and the status state machine.
package orders

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/httpx"
)

const (
	Placed    = "PLACED"
	Accepted  = "ACCEPTED"
	Ready     = "READY"
	PickedUp  = "PICKED_UP"
	Delivered = "DELIVERED"
	Cancelled = "CANCELLED"
)

var (
	errKeyRequired = httpx.NewError(http.StatusBadRequest, "IDEMPOTENCY_KEY_REQUIRED", "the Idempotency-Key header is required (1-255 characters)")
	errKeyReused   = httpx.NewError(http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED", "this Idempotency-Key was already used with a different request body")
	errOrderGone   = httpx.NewError(http.StatusNotFound, "ORDER_NOT_FOUND", "order not found")
	errUnpaid      = httpx.NewError(http.StatusConflict, "PAYMENT_PENDING", "the order cannot be accepted until payment succeeds")
	errReplay      = errors.New("idempotency key already stored")
)

func illegal(from, to string) error {
	return httpx.NewError(http.StatusConflict, "ILLEGAL_TRANSITION", "the order cannot move from "+from+" to "+to).
		WithDetails(map[string]any{"from": from, "to": to})
}

// Point is a latitude/longitude pair.
type Point struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

type item struct {
	Name     string   `json:"name"`
	Quantity *int     `json:"quantity"`
	Price    *float64 `json:"price,omitempty"`
}

type createRequest struct {
	RestaurantID string   `json:"restaurant_id"`
	Items        []item   `json:"items"`
	Total        *float64 `json:"total"`
	Dropoff      *Point   `json:"dropoff"`
}

// Order is the JSON shape every order endpoint returns.
type Order struct {
	ID            string          `json:"id"`
	Status        string          `json:"status"`
	PaymentStatus string          `json:"payment_status"`
	Total         float64         `json:"total"`
	Currency      string          `json:"currency"`
	CustomerID    string          `json:"customer_id"`
	RestaurantID  string          `json:"restaurant_id"`
	RiderID       *string         `json:"rider_id"`
	Items         json.RawMessage `json:"items"`
	Pickup        Point           `json:"pickup"`
	Dropoff       Point           `json:"dropoff"`
	CancelReason  *string         `json:"cancel_reason,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
	PaidAt        *time.Time      `json:"paid_at,omitempty"`
	AcceptedAt    *time.Time      `json:"accepted_at,omitempty"`
	ReadyAt       *time.Time      `json:"ready_at,omitempty"`
	AssignedAt    *time.Time      `json:"assigned_at,omitempty"`
	PickedUpAt    *time.Time      `json:"picked_up_at,omitempty"`
	DeliveredAt   *time.Time      `json:"delivered_at,omitempty"`
	CancelledAt   *time.Time      `json:"cancelled_at,omitempty"`
}

// pgxQuerier is satisfied by both the pool and a transaction.
type pgxQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Routes is mounted at /api/orders behind auth.Middleware. onStatus is called after every status change
// (it notifies trackers and, on READY, queues dispatch). If it fails, the dispatch reconciler still
// picks READY orders up.
func Routes(db *pgxpool.Pool, onStatus func(ctx context.Context, orderID, status string) error) chi.Router {
	r := chi.NewRouter()
	r.With(auth.Require(auth.Customer)).Post("/", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error { return create(w, r, db) }))
	r.Get("/{id}", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error { return get(w, r, db) }))
	r.Post("/{id}/status", httpx.Handler(func(w http.ResponseWriter, r *http.Request) error { return updateStatus(w, r, db, onStatus) }))
	return r
}

func create(w http.ResponseWriter, r *http.Request, db *pgxpool.Pool) error {
	ctx, me := r.Context(), auth.FromContext(r.Context())
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 255 {
		return errKeyRequired
	}
	var req createRequest
	if err := httpx.DecodeLoose(w, r, &req); err != nil { // loose: clients may send extra fields like notes
		return err
	}
	paise, err := validate(&req)
	if err != nil {
		return err
	}
	normalized, _ := json.Marshal(req)
	sum := sha256.Sum256(normalized)
	hash := hex.EncodeToString(sum[:])

	// A retry: answer from the stored key without starting a transaction.
	if o, err := replay(ctx, db, me.ID, key, hash); err == nil {
		w.Header().Set("Idempotent-Replayed", "true")
		httpx.JSON(w, http.StatusCreated, o)
		return nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}

	var id string
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		var rLat, rLng float64
		err := tx.QueryRow(ctx, `SELECT lat, lng FROM restaurants WHERE id = $1`, req.RestaurantID).Scan(&rLat, &rLng)
		if errors.Is(err, pgx.ErrNoRows) {
			return httpx.ValidationError{"restaurant_id": "no such restaurant"}.Err()
		} else if err != nil {
			return err
		}
		if req.Dropoff == nil { // shortcut: no customer address book, so a missing dropoff means pickup at the restaurant
			req.Dropoff = &Point{rLat, rLng}
		}
		items, _ := json.Marshal(req.Items)
		if err := tx.QueryRow(ctx, `INSERT INTO orders (customer_id, restaurant_id, items, total, dropoff_lat, dropoff_lng)
			VALUES ($1, $2, $3, $4::numeric / 100, $5, $6) RETURNING id::text`,
			me.ID, req.RestaurantID, items, paise, req.Dropoff.Lat, req.Dropoff.Lng).Scan(&id); err != nil {
			return err
		}
		// Concurrent requests with the same key block here until the first commits, then insert nothing.
		tag, err := tx.Exec(ctx, `INSERT INTO idempotency_keys (customer_id, key, request_hash, order_id)
			VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`, me.ID, key, hash, id)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return errReplay // roll back our duplicate order
		}
		return addEvent(ctx, tx, id, "ORDER_PLACED", "", Placed, me, nil)
	})
	if errors.Is(err, errReplay) {
		o, err := replay(ctx, db, me.ID, key, hash)
		if err != nil {
			return err
		}
		w.Header().Set("Idempotent-Replayed", "true")
		httpx.JSON(w, http.StatusCreated, o)
		return nil
	}
	if err != nil {
		return err
	}
	o, err := Load(ctx, db, id)
	if err != nil {
		return err
	}
	httpx.JSON(w, http.StatusCreated, o)
	return nil
}

// validate checks the body and returns the order total in paise.
// The total is the client's "total" if given, otherwise the sum of price × quantity.
func validate(req *createRequest) (int64, error) {
	v := httpx.ValidationError{}
	if !isUUID(req.RestaurantID) {
		v.Add("restaurant_id", "must be a restaurant id")
	}
	if len(req.Items) == 0 || len(req.Items) > 100 {
		v.Add("items", "must have 1 to 100 items")
	}
	var sum int64
	priced := true
	for i := range req.Items {
		it := &req.Items[i]
		if it.Quantity == nil {
			one := 1
			it.Quantity = &one
		}
		if *it.Quantity < 1 || *it.Quantity > 100 {
			v.Add("items", "quantity must be 1 to 100")
		}
		switch {
		case it.Price == nil:
			priced = false
		case *it.Price < 0 || *it.Price > 1e6:
			v.Add("items", "price must be between 0 and 1000000")
		default:
			sum += int64(math.Round(*it.Price*100)) * int64(*it.Quantity)
		}
	}
	switch {
	case req.Total != nil:
		sum = int64(math.Round(*req.Total * 100))
	case !priced:
		v.Add("total", "required when items have no price")
	}
	if sum <= 0 || sum > 1e8 {
		v.Add("total", "must be more than 0 and at most 1000000")
	}
	if d := req.Dropoff; d != nil && (d.Lat < -90 || d.Lat > 90 || d.Lng < -180 || d.Lng > 180) {
		v.Add("dropoff", "lat must be in [-90, 90] and lng in [-180, 180]")
	}
	return sum, v.Err()
}

func replay(ctx context.Context, db *pgxpool.Pool, customerID, key, hash string) (*Order, error) {
	var storedHash, orderID string
	err := db.QueryRow(ctx, `SELECT request_hash, order_id::text FROM idempotency_keys WHERE customer_id = $1 AND key = $2`,
		customerID, key).Scan(&storedHash, &orderID)
	if err != nil {
		return nil, err
	}
	if storedHash != hash {
		return nil, errKeyReused
	}
	return Load(ctx, db, orderID)
}

func get(w http.ResponseWriter, r *http.Request, db *pgxpool.Pool) error {
	o, err := Visible(r, db)
	if err != nil {
		return err
	}
	httpx.JSON(w, http.StatusOK, o)
	return nil
}

// Visible loads the order in the URL, or 404s if it doesn't exist or isn't the caller's to see
// (404 rather than 403, so ids of other people's orders aren't confirmed).
func Visible(r *http.Request, db *pgxpool.Pool) (*Order, error) {
	ctx, me := r.Context(), auth.FromContext(r.Context())
	id := chi.URLParam(r, "id")
	if !isUUID(id) {
		return nil, errOrderGone
	}
	o, err := Load(ctx, db, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errOrderGone
	} else if err != nil {
		return nil, err
	}
	ok := false
	switch me.Role {
	case auth.Admin:
		ok = true
	case auth.Customer:
		ok = o.CustomerID == me.ID
	case auth.Restaurant:
		ok = o.RestaurantID == me.ID
	case auth.Rider:
		// The assigned rider, or a rider who was offered it.
		ok = o.RiderID != nil && *o.RiderID == me.ID
		if !ok {
			err = db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM dispatch_offers WHERE order_id = $1 AND rider_id = $2)`, id, me.ID).Scan(&ok)
		}
	}
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errOrderGone
	}
	return o, nil
}

func Load(ctx context.Context, db *pgxpool.Pool, id string) (*Order, error) {
	var o Order
	err := db.QueryRow(ctx, `SELECT o.id::text, status, payment_status, total::float8, currency, customer_id::text,
			restaurant_id::text, rider_id::text, items, r.lat, r.lng, dropoff_lat, dropoff_lng, cancel_reason, created_at, updated_at,
			paid_at, accepted_at, ready_at, assigned_at, picked_up_at, delivered_at, cancelled_at
		FROM orders o JOIN restaurants r ON r.id = o.restaurant_id WHERE o.id = $1`, id).Scan(&o.ID, &o.Status, &o.PaymentStatus, &o.Total, &o.Currency, &o.CustomerID,
		&o.RestaurantID, &o.RiderID, &o.Items, &o.Pickup.Lat, &o.Pickup.Lng, &o.Dropoff.Lat, &o.Dropoff.Lng, &o.CancelReason, &o.CreatedAt, &o.UpdatedAt,
		&o.PaidAt, &o.AcceptedAt, &o.ReadyAt, &o.AssignedAt, &o.PickedUpAt, &o.DeliveredAt, &o.CancelledAt)
	return &o, err
}

func addEvent(ctx context.Context, tx pgx.Tx, orderID, typ, from, to string, actor auth.Principal, data map[string]any) error {
	if data == nil {
		data = map[string]any{}
	}
	_, err := tx.Exec(ctx, `INSERT INTO order_events (order_id, type, from_status, to_status, actor_role, actor_id, data)
		VALUES ($1, $2, NULLIF($3, ''), NULLIF($4, ''), $5, $6, $7)`, orderID, typ, from, to, string(actor.Role), actor.ID, data)
	return err
}

func isUUID(s string) bool {
	var u pgtype.UUID
	return u.Scan(s) == nil
}
