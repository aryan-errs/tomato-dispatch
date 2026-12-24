package dispatch

import (
	"errors"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/httpx"
	"github.com/aryan-errs/tomato-dispatch/internal/orders"
	"github.com/aryan-errs/tomato-dispatch/internal/tracking"
)

var (
	errOfferGone    = httpx.NewError(http.StatusNotFound, "OFFER_NOT_FOUND", "offer not found")
	errOfferExpired = httpx.NewError(http.StatusConflict, "OFFER_EXPIRED", "the offer expired and has moved to another rider")
	errOfferClosed  = httpx.NewError(http.StatusConflict, "OFFER_CLOSED", "the offer was withdrawn")
	errAtCapacity   = httpx.NewError(http.StatusConflict, "RIDER_AT_CAPACITY", "you are already carrying as many orders as you can")
	errOrderTaken   = httpx.NewError(http.StatusConflict, "ORDER_UNAVAILABLE", "the order is no longer waiting for a rider")
)

type offer struct {
	OfferID   string    `json:"offer_id"`
	OrderID   string    `json:"order_id"`
	ExpiresAt time.Time `json:"expires_at"`
	DistanceM int       `json:"distance_m"`
}

// Offers serves GET /api/riders/{id}/offers: the rider's open, unexpired offers.
func (d *Dispatcher) Offers() http.HandlerFunc {
	return httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		rows, err := d.db.Query(r.Context(), `SELECT id::text, order_id::text, expires_at, distance_m::int
			FROM dispatch_offers WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > now() ORDER BY created_at`,
			chi.URLParam(r, "id"))
		if err != nil {
			return err
		}
		list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[offer])
		if err != nil {
			return err
		}
		if list == nil {
			list = []offer{}
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"offers": list})
		return nil
	})
}

// Accept serves POST /api/riders/{id}/offers/{offerId}/accept.
// Every step is conditional; any step changing nothing rolls the whole thing back with a 409.
func (d *Dispatcher) Accept() http.HandlerFunc {
	return httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		ctx, me := r.Context(), auth.FromContext(r.Context())
		offerID := chi.URLParam(r, "offerId")
		var u pgtype.UUID
		if u.Scan(offerID) != nil {
			return errOfferGone
		}
		var orderID string
		err := pgx.BeginFunc(ctx, d.db, func(tx pgx.Tx) error {
			var status string
			var live bool
			if err := tx.QueryRow(ctx, `SELECT order_id::text, status, expires_at > now() FROM dispatch_offers WHERE id = $1 AND rider_id = $2`,
				offerID, me.ID).Scan(&orderID, &status, &live); errors.Is(err, pgx.ErrNoRows) {
				return errOfferGone
			} else if err != nil {
				return err
			}
			// Lock order: order row, then offer, then rider; the same as dispatch and status changes.
			if _, err := tx.Exec(ctx, `SELECT 1 FROM orders WHERE id = $1 FOR UPDATE`, orderID); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `UPDATE dispatch_offers SET status = 'ACCEPTED', responded_at = now()
				WHERE id = $1 AND rider_id = $2 AND status = 'PENDING' AND expires_at > now()`, offerID, me.ID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				// Re-read under the order lock: the expirer or a cancel may have just changed it.
				if err := tx.QueryRow(ctx, `SELECT status, expires_at > now() FROM dispatch_offers WHERE id = $1`, offerID).Scan(&status, &live); err != nil {
					return err
				}
				switch {
				case status == "ACCEPTED":
					return nil // the rider retried a successful accept
				case status == "EXPIRED" || (status == "PENDING" && !live):
					return errOfferExpired
				default:
					return errOfferClosed
				}
			}
			if tag, err = tx.Exec(ctx, `UPDATE riders SET active_load = active_load + 1 WHERE id = $1 AND active_load < capacity`, me.ID); err != nil {
				return err
			} else if tag.RowsAffected() == 0 {
				return errAtCapacity
			}
			if tag, err = tx.Exec(ctx, `UPDATE orders SET rider_id = $2, assigned_at = now(), updated_at = now()
				WHERE id = $1 AND rider_id IS NULL AND status = 'READY'`, orderID, me.ID); err != nil {
				return err
			} else if tag.RowsAffected() == 0 {
				return errOrderTaken
			}
			_, err = tx.Exec(ctx, `INSERT INTO order_events (order_id, type, actor_role, actor_id, data) VALUES ($1, 'RIDER_ASSIGNED', 'rider', $2, $3)`,
				orderID, me.ID, map[string]any{"offer_id": offerID})
			return err
		})
		if err != nil {
			return err
		}
		_ = tracking.Notify(ctx, d.rdb, orderID) // best effort
		o, err := orders.Load(ctx, d.db, orderID)
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"offer_id": offerID, "order_id": orderID, "status": "ACCEPTED", "order": o})
		return nil
	})
}
