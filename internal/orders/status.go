package orders

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/auth"
	"github.com/aryan-errs/tomato-dispatch/internal/httpx"
)

// transition says who may move an order into a status, and from which statuses.
type transition struct {
	from  []string
	roles []auth.Role
}

var transitions = map[string]transition{
	Accepted:  {[]string{Placed}, []auth.Role{auth.Restaurant}},
	Ready:     {[]string{Accepted}, []auth.Role{auth.Restaurant}},
	PickedUp:  {[]string{Ready}, []auth.Role{auth.Rider}},
	Delivered: {[]string{PickedUp}, []auth.Role{auth.Rider}},
	Cancelled: {[]string{Placed, Accepted, Ready, PickedUp}, []auth.Role{auth.Customer, auth.Restaurant, auth.Admin}},
}

// Who may cancel from where: customers before the food is ready, restaurants until pickup, admins until delivery.
var cancelFrom = map[auth.Role][]string{
	auth.Customer:   {Placed, Accepted},
	auth.Restaurant: {Placed, Accepted, Ready},
	auth.Admin:      {Placed, Accepted, Ready, PickedUp},
}

// Column stamped with the time an order enters each status. Constants only: they go into SQL.
var stampColumn = map[string]string{
	Accepted: "accepted_at", Ready: "ready_at", PickedUp: "picked_up_at", Delivered: "delivered_at", Cancelled: "cancelled_at",
}

type statusRequest struct {
	Status string `json:"status"`
	Reason string `json:"reason"`
}

func updateStatus(w http.ResponseWriter, r *http.Request, db *pgxpool.Pool, onStatus func(context.Context, string, string) error) error {
	ctx, me := r.Context(), auth.FromContext(r.Context())
	o, err := Visible(r, db)
	if err != nil {
		return err
	}
	var req statusRequest
	if err := httpx.Decode(w, r, &req); err != nil {
		return err
	}
	to := strings.ToUpper(strings.TrimSpace(req.Status))
	t, known := transitions[to]
	if !known {
		return httpx.ValidationError{"status": "must be one of ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED"}.Err()
	}
	if len(req.Reason) > 500 {
		return httpx.ValidationError{"reason": "must be at most 500 characters"}.Err()
	}

	// Role, then ownership: a customer can't accept, and a rider can only move orders assigned to them.
	if !slices.Contains(t.roles, me.Role) ||
		(me.Role == auth.Rider && (o.RiderID == nil || *o.RiderID != me.ID)) {
		return httpx.ErrForbidden
	}
	from := t.from
	if to == Cancelled {
		from = cancelFrom[me.Role]
	}
	if !slices.Contains(from, o.Status) {
		return illegal(o.Status, to)
	}
	if to == Accepted && o.PaymentStatus != "PAID" {
		return errUnpaid
	}

	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		// The status guard makes this a compare-and-set: if anyone moved the order since we read it, 0 rows change.
		// It also locks the order row first; dispatch locks orders before offers and riders too, so they can't deadlock.
		var riderID *string
		err := tx.QueryRow(ctx, `UPDATE orders SET status = $2, updated_at = now(), `+stampColumn[to]+` = now(),
				cancel_reason = CASE WHEN $2 = 'CANCELLED' THEN NULLIF($4, '') ELSE cancel_reason END
			WHERE id = $1 AND status = $3 AND ($2 <> 'ACCEPTED' OR payment_status = 'PAID')
			RETURNING rider_id::text`, o.ID, to, o.Status, req.Reason).Scan(&riderID)
		if errors.Is(err, pgx.ErrNoRows) {
			return illegal(o.Status, to)
		} else if err != nil {
			return err
		}
		if to == Cancelled {
			if _, err := tx.Exec(ctx, `UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = now()
				WHERE order_id = $1 AND status = 'PENDING'`, o.ID); err != nil {
				return err
			}
		}
		// The rider is done with this order: free the capacity it held.
		if riderID != nil && (to == Delivered || to == Cancelled) {
			if _, err := tx.Exec(ctx, `UPDATE riders SET active_load = active_load - 1 WHERE id = $1`, *riderID); err != nil {
				return err
			}
		}
		var data map[string]any
		if req.Reason != "" {
			data = map[string]any{"reason": req.Reason}
		}
		return addEvent(ctx, tx, o.ID, "STATUS_CHANGED", o.Status, to, me, data)
	})
	if err != nil {
		return err
	}
	if onStatus != nil {
		if err := onStatus(ctx, o.ID, to); err != nil {
			slog.WarnContext(ctx, "status hook failed; the dispatch reconciler covers READY orders", "order_id", o.ID, "err", err)
		}
	}
	if o, err = Load(ctx, db, o.ID); err != nil {
		return err
	}
	httpx.JSON(w, http.StatusOK, o)
	return nil
}
