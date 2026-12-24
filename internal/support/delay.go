// Package support answers customers' "where is my order?" / "why is it late?" from real data, through
// Claude tool calls (or a template when Claude isn't configured), and classifies delays for ops.
package support

import (
	"fmt"
	"time"

	"github.com/aryan-errs/tomato-dispatch/internal/orders"
	"github.com/aryan-errs/tomato-dispatch/internal/tracking"
)

// How long each stage may take before the order counts as delayed at that stage.
const (
	payWithin       = 5 * time.Minute
	acceptWithin    = 5 * time.Minute
	kitchenGrace    = 5 * time.Minute // on top of tracking.PrepTime
	assignWithin    = 3 * time.Minute
	pickupWithin    = 15 * time.Minute
	transitGrace    = 5 * time.Minute // on top of 1.5 × the expected ride
	transitSlowdown = 1.5
)

// Reason is one cause of delay, computed from timestamps: never from the model.
type Reason struct {
	Code   string `json:"code"`
	Detail string `json:"detail"`
}

// Classify returns why an active order is late, or nil if it's on time or finished.
// expiredOffers is how many rider offers for it lapsed (it sharpens NO_RIDER_AVAILABLE).
func Classify(o *orders.Order, expiredOffers int, now time.Time) []Reason {
	since := func(t *time.Time) time.Duration {
		if t == nil {
			return 0
		}
		return now.Sub(*t)
	}
	mins := func(d time.Duration) int { return int(d.Minutes()) }
	switch o.Status {
	case orders.Placed:
		if o.PaymentStatus != "PAID" {
			if d := now.Sub(o.CreatedAt); d > payWithin {
				return []Reason{{"PAYMENT_PENDING", fmt.Sprintf("payment has not been confirmed %d min after ordering", mins(d))}}
			}
		} else if d := since(o.PaidAt); d > acceptWithin {
			return []Reason{{"RESTAURANT_SLOW_TO_ACCEPT", fmt.Sprintf("paid %d min ago, the restaurant has not accepted yet", mins(d))}}
		}
	case orders.Accepted:
		if d := since(o.AcceptedAt); d > tracking.PrepTime+kitchenGrace {
			return []Reason{{"KITCHEN_SLOW", fmt.Sprintf("the kitchen has been preparing for %d min (usually about %d)", mins(d), mins(tracking.PrepTime))}}
		}
	case orders.Ready:
		if o.RiderID == nil {
			if d := since(o.ReadyAt); d > assignWithin {
				detail := fmt.Sprintf("food has been ready for %d min and no rider has accepted it yet", mins(d))
				if expiredOffers > 0 {
					detail += fmt.Sprintf(" (%d rider offers expired)", expiredOffers)
				}
				return []Reason{{"NO_RIDER_AVAILABLE", detail}}
			}
		} else if d := since(o.AssignedAt); d > pickupWithin {
			return []Reason{{"RIDER_SLOW_TO_PICKUP", fmt.Sprintf("a rider was assigned %d min ago and has not picked up yet", mins(d))}}
		}
	case orders.PickedUp:
		limit := time.Duration(float64(tracking.Travel(o.Pickup, o.Dropoff))*transitSlowdown) + transitGrace
		if d := since(o.PickedUpAt); d > limit {
			return []Reason{{"RIDER_DELAYED_IN_TRANSIT", fmt.Sprintf("picked up %d min ago; the ride usually takes about %d", mins(d), mins(tracking.Travel(o.Pickup, o.Dropoff)))}}
		}
	}
	return nil
}
