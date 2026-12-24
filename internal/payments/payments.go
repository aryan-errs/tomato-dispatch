// Package payments serves POST /api/payments/webhook: the mock provider's signed payment events.
package payments

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aryan-errs/tomato-dispatch/internal/httpx"
)

var (
	errBadSignature = httpx.NewError(http.StatusUnauthorized, "INVALID_SIGNATURE", "X-Signature is missing or does not match the body")
	errStale        = httpx.NewError(http.StatusUnauthorized, "SIGNATURE_EXPIRED", "the X-Signature timestamp is outside the allowed window")
	errDuplicate    = httpx.NewError(http.StatusConflict, "DUPLICATE_EVENT", "this event id was already processed")
	errNoOrder      = httpx.NewError(http.StatusNotFound, "ORDER_NOT_FOUND", "order not found")
	errAmount       = httpx.NewError(http.StatusUnprocessableEntity, "AMOUNT_MISMATCH", "the amount does not equal the order total")
)

type event struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Data struct {
		OrderID string      `json:"order_id"`
		Amount  json.Number `json:"amount"` // kept as text so it compares exactly against numeric(12,2)
	} `json:"data"`
}

// Handler verifies the signature over the raw body before parsing anything.
func Handler(db *pgxpool.Pool, secret string, tolerance time.Duration) http.HandlerFunc {
	return httpx.Handler(func(w http.ResponseWriter, r *http.Request) error {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			return httpx.ErrBadRequest.WithDetails(map[string]any{"reason": "body is unreadable or too large"})
		}
		if err := verify(r.Header.Get("X-Signature"), raw, secret, tolerance, time.Now()); err != nil {
			return err
		}
		var ev event
		if err := json.Unmarshal(raw, &ev); err != nil {
			return httpx.ErrBadRequest.WithDetails(map[string]any{"reason": "body must be a JSON event"})
		}
		if err := validate(ev); err != nil {
			return err
		}

		outcome := "ignored" // only payment.succeeded changes anything
		err = pgx.BeginFunc(r.Context(), db, func(tx pgx.Tx) error {
			ctx := r.Context()
			// Claim the event id first. A concurrent copy waits here for our commit, then inserts nothing.
			// If processing fails below, the rollback releases the id so a corrected retry can go through.
			var orderID, amount any
			if ev.Type == "payment.succeeded" {
				orderID, amount = ev.Data.OrderID, ev.Data.Amount.String()
			}
			tag, err := tx.Exec(ctx, `INSERT INTO payment_events (event_id, type, order_id, amount, outcome)
				VALUES ($1, $2, $3, $4, 'pending') ON CONFLICT DO NOTHING`, ev.ID, ev.Type, orderID, amount)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return errDuplicate
			}
			if ev.Type == "payment.succeeded" {
				if outcome, err = markPaid(ctx, tx, ev); err != nil {
					return err
				}
			}
			_, err = tx.Exec(ctx, `UPDATE payment_events SET outcome = $2 WHERE event_id = $1`, ev.ID, outcome)
			return err
		})
		if err != nil {
			return err
		}
		httpx.JSON(w, http.StatusOK, map[string]any{"received": true, "outcome": outcome})
		return nil
	})
}

func markPaid(ctx context.Context, tx pgx.Tx, ev event) (string, error) {
	var status string
	var matches bool
	err := tx.QueryRow(ctx, `SELECT payment_status, total = $2::numeric FROM orders WHERE id = $1 FOR UPDATE`,
		ev.Data.OrderID, ev.Data.Amount.String()).Scan(&status, &matches)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return "", errNoOrder
	case err != nil:
		return "", err
	case !matches:
		return "", errAmount
	case status == "PAID":
		return "already_paid", nil // a second, different event for the same payment: nothing to do
	}
	if _, err := tx.Exec(ctx, `UPDATE orders SET payment_status = 'PAID', paid_at = now(), updated_at = now() WHERE id = $1`,
		ev.Data.OrderID); err != nil {
		return "", err
	}
	_, err = tx.Exec(ctx, `INSERT INTO order_events (order_id, type, actor_role, data) VALUES ($1, 'PAYMENT_SUCCEEDED', 'payment_provider', $2)`,
		ev.Data.OrderID, map[string]any{"event_id": ev.ID, "amount": ev.Data.Amount})
	return "paid", err
}

// verify checks X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>.
// Several v1 values are allowed (secret rotation); any match passes.
func verify(header string, body []byte, secret string, tolerance time.Duration, now time.Time) error {
	var ts string
	var sigs [][]byte
	for part := range strings.SplitSeq(header, ",") {
		k, v, _ := strings.Cut(strings.TrimSpace(part), "=")
		switch k {
		case "t":
			ts = v
		case "v1":
			if b, err := hex.DecodeString(v); err == nil {
				sigs = append(sigs, b)
			}
		}
	}
	t, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || len(sigs) == 0 {
		return errBadSignature
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts + "."))
	mac.Write(body)
	want := mac.Sum(nil)
	ok := false
	for _, s := range sigs {
		ok = ok || hmac.Equal(s, want) // constant time
	}
	if !ok {
		return errBadSignature
	}
	// Checked after the signature, so a forger can't learn anything from the timestamp error.
	if d := now.Sub(time.Unix(t, 0)); d > tolerance || d < -tolerance {
		return errStale
	}
	return nil
}

func validate(ev event) error {
	v := httpx.ValidationError{}
	if ev.ID == "" || len(ev.ID) > 255 {
		v.Add("id", "required, at most 255 characters")
	}
	if ev.Type == "" || len(ev.Type) > 100 {
		v.Add("type", "required, at most 100 characters")
	}
	if ev.Type == "payment.succeeded" {
		var u pgtype.UUID
		if u.Scan(ev.Data.OrderID) != nil {
			v.Add("data.order_id", "must be an order id")
		}
		if f, err := ev.Data.Amount.Float64(); err != nil || f <= 0 || f >= 1e9 {
			v.Add("data.amount", "must be a positive number below 1000000000")
		}
	}
	return v.Err()
}
