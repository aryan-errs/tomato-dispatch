// Package tracking streams an order's status, rider position and ETA to its customer over SSE.
package tracking

import (
	"math"
	"time"

	"github.com/aryan-errs/tomato-dispatch/internal/orders"
)

// shortcut: straight-line distance × a road factor at a fixed city speed, and a fixed prep time.
// Good enough to update smoothly as the rider moves; swap in a routing API and per-restaurant prep stats for accuracy.
const (
	speedMps        = 20 / 3.6 // 20 km/h, city riding
	roadFactor      = 1.3      // roads are ~30% longer than the straight line
	PrepTime        = 15 * time.Minute
	assignAllowance = 2 * time.Minute // READY with no rider yet: time to find one and reach the restaurant
)

func distanceM(a, b orders.Point) float64 {
	const r = 6371000.0
	rad := math.Pi / 180
	dLat, dLng := (b.Lat-a.Lat)*rad, (b.Lng-a.Lng)*rad
	h := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(a.Lat*rad)*math.Cos(b.Lat*rad)*math.Sin(dLng/2)*math.Sin(dLng/2)
	return 2 * r * math.Asin(math.Sqrt(h))
}

// Travel estimates riding time between two points.
func Travel(a, b orders.Point) time.Duration {
	return time.Duration(distanceM(a, b) * roadFactor / speedMps * float64(time.Second))
}

// ETA estimates time until delivery. rider is the rider's last position, nil if unknown.
// It returns nil once the order is delivered or cancelled.
func ETA(o *orders.Order, rider *orders.Point, now time.Time) *time.Duration {
	var d time.Duration
	leg := Travel(o.Pickup, o.Dropoff)
	switch {
	case o.Status == orders.Placed:
		d = PrepTime + assignAllowance + leg
	case o.Status == orders.Accepted:
		started := now
		if o.AcceptedAt != nil {
			started = *o.AcceptedAt
		}
		d = max(PrepTime-now.Sub(started), 0) + assignAllowance + leg
	case o.Status == orders.Ready && rider == nil:
		d = assignAllowance + leg
	case o.Status == orders.Ready:
		d = Travel(*rider, o.Pickup) + leg
	case o.Status == orders.PickedUp && rider != nil:
		d = Travel(*rider, o.Dropoff)
	case o.Status == orders.PickedUp:
		d = leg // rider offline for a moment: assume they're still near the restaurant
	default:
		return nil
	}
	d = d.Round(time.Second)
	return &d
}
