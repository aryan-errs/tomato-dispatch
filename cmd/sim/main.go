// Command sim drives the public API like a city full of people: N moving riders pinging every 5 s,
// customers placing M orders spread over a duration, signed payments, restaurants accepting and
// marking food ready, riders accepting offers, picking up and delivering.
//
// It reports throughput and ready→assigned latency, and checks from outside that no order was ever
// accepted by two riders and no rider held more orders than their capacity.
//
//	go run ./cmd/sim -base http://localhost:8080 -riders 100 -orders 300 -duration 2m -speed 15
package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var (
	base     = flag.String("base", "http://localhost:8080", "API base URL")
	secret   = flag.String("secret", "whsec_aiopen_r2_test", "payment webhook secret")
	nRiders  = flag.Int("riders", 100, "riders")
	nOrders  = flag.Int("orders", 200, "orders")
	nRest    = flag.Int("restaurants", 20, "restaurants")
	capacity = flag.Int("capacity", 2, "orders a rider can carry")
	duration = flag.Duration("duration", 2*time.Minute, "spread order placement over this long")
	drain    = flag.Duration("drain", 3*time.Minute, "after placing, wait at most this long for deliveries")
	speed    = flag.Float64("speed", 1, "time multiplier for rider movement and kitchen prep (riders ride at 20 km/h × speed)")
	lat0     = flag.Float64("lat", 12.9716, "city centre latitude")
	lng0     = flag.Float64("lng", 77.5946, "city centre longitude")
)

type actor struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

type point struct{ Lat, Lng float64 }

var client = &http.Client{Timeout: 15 * time.Second}

// stats
var (
	statusCounts                                   sync.Map // "METHOD path-kind CODE" → *atomic.Int64
	placed, ready, assigned, delivered, violations atomic.Int64
	latMu                                          sync.Mutex
	assignLatency                                  []time.Duration
	readyAt                                        sync.Map // orderID → time.Time
	acceptedBy                                     sync.Map // orderID → riderID
)

func count(kind string, code int) {
	v, _ := statusCounts.LoadOrStore(fmt.Sprintf("%s %d", kind, code), &atomic.Int64{})
	v.(*atomic.Int64).Add(1)
}

func call(kind, method, path, token string, body any, headers map[string]string, out any) int {
	var rd io.Reader
	if b, ok := body.([]byte); ok {
		rd = bytes.NewReader(b)
	} else if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, *base+path, rd)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := client.Do(req)
	if err != nil {
		count(kind+" neterr", 0)
		return 0
	}
	defer res.Body.Close()
	count(kind, res.StatusCode)
	if out != nil {
		_ = json.NewDecoder(res.Body).Decode(out)
	}
	return res.StatusCode
}

func main() {
	flag.Parse()
	var actors struct{ Riders, Restaurants, Customers []actor }
	if code := call("eval", "POST", "/api/eval/actors", "", map[string]any{
		"riders": *nRiders, "restaurants": *nRest, "customers": *nOrders / 2,
		"near": map[string]float64{"lat": *lat0, "lng": *lng0}, "rider_capacity": *capacity,
	}, nil, &actors); code != 200 {
		fmt.Fprintf(os.Stderr, "eval actors: HTTP %d (is EVAL_ENABLED=true?)\n", code)
		os.Exit(1)
	}
	var restInfo = make(map[string]point)
	fmt.Printf("created %d riders, %d restaurants, %d customers\n", len(actors.Riders), len(actors.Restaurants), len(actors.Customers))

	stop := make(chan struct{})
	var riderWG sync.WaitGroup
	for _, r := range actors.Riders {
		riderWG.Go(func() { runRider(r, scatter(point{*lat0, *lng0}, 0.03), stop) })
	}
	time.Sleep(2 * time.Second) // first pings land

	start := time.Now()
	var orderWG sync.WaitGroup
	interval := *duration / time.Duration(*nOrders)
	var restMu sync.Mutex
	for i := range *nOrders {
		cust := actors.Customers[i%len(actors.Customers)]
		rest := actors.Restaurants[i%len(actors.Restaurants)]
		orderWG.Go(func() { runOrder(i, cust, rest, &restMu, restInfo) })
		time.Sleep(interval)
	}
	fmt.Printf("placed %d orders in %v\n", placed.Load(), time.Since(start).Round(time.Second))
	orderWG.Wait()

	deadline := time.Now().Add(*drain)
	for delivered.Load() < ready.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Second)
	}
	close(stop)
	riderWG.Wait()
	report(time.Since(start))
}

// runOrder: place → pay (signed webhook) → restaurant accepts → prep → READY.
func runOrder(i int, cust, rest actor, restMu *sync.Mutex, restInfo map[string]point) {
	var o struct {
		ID     string
		Total  float64
		Pickup point
	}
	price := float64(100 + rand.IntN(400))
	body := map[string]any{"restaurant_id": rest.ID, "items": []map[string]any{{"name": "thali", "quantity": 1, "price": price}}}
	key := map[string]string{"Idempotency-Key": fmt.Sprintf("sim-%d-%d", time.Now().UnixNano(), i)}
	// Dropoff within ~3 km of the restaurant: the server knows where the restaurant is; we place the
	// first order without a dropoff to learn it, then the rest with one.
	restMu.Lock()
	p, known := restInfo[rest.ID]
	restMu.Unlock()
	if known {
		d := scatter(p, 0.027)
		body["dropoff"] = map[string]float64{"lat": d.Lat, "lng": d.Lng}
	}
	if call("orders.create", "POST", "/api/orders", cust.Token, body, key, &o) != 201 {
		return
	}
	// The same request again must return the same order (idempotency).
	var again struct{ ID string }
	call("orders.create(replay)", "POST", "/api/orders", cust.Token, body, key, &again)
	if again.ID != o.ID {
		violations.Add(1)
		fmt.Printf("VIOLATION: idempotent replay returned %s, want %s\n", again.ID, o.ID)
	}
	placed.Add(1)
	restMu.Lock()
	restInfo[rest.ID] = o.Pickup
	restMu.Unlock()

	ev, _ := json.Marshal(map[string]any{"id": "evt_sim_" + o.ID, "type": "payment.succeeded", "data": map[string]any{"order_id": o.ID, "amount": o.Total}})
	t := strconv.FormatInt(time.Now().Unix(), 10)
	mac := hmac.New(sha256.New, []byte(*secret))
	mac.Write([]byte(t + "." + string(ev)))
	sig := map[string]string{"X-Signature": "t=" + t + ",v1=" + hex.EncodeToString(mac.Sum(nil))}
	if call("payments.webhook", "POST", "/api/payments/webhook", "", ev, sig, nil) != 200 {
		return
	}
	call("payments.webhook(replay)", "POST", "/api/payments/webhook", "", ev, sig, nil) // must be rejected

	if call("orders.status", "POST", "/api/orders/"+o.ID+"/status", rest.Token, map[string]string{"status": "ACCEPTED"}, nil, nil) != 200 {
		return
	}
	time.Sleep(time.Duration(float64(3+rand.IntN(8)) * float64(time.Minute) / *speed)) // 3–10 min of kitchen prep, scaled
	if call("orders.status", "POST", "/api/orders/"+o.ID+"/status", rest.Token, map[string]string{"status": "READY"}, nil, nil) == 200 {
		readyAt.Store(o.ID, time.Now())
		ready.Add(1)
	}
}

type job struct {
	orderID         string
	pickup, dropoff point
	pickedUp        bool
}

// runRider moves toward the current job, pings every 5 s, polls offers every second and accepts them.
func runRider(r actor, pos point, stop <-chan struct{}) {
	var jobs []job
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	lastPing := time.Time{}
	stepM := 20 / 3.6 * *speed // metres per 1 s tick
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
		}
		if len(jobs) > 0 {
			j := &jobs[0]
			target := j.pickup
			if j.pickedUp {
				target = j.dropoff
			}
			pos = moveToward(pos, target, stepM)
			if pos == target {
				if !j.pickedUp {
					if call("orders.status", "POST", "/api/orders/"+j.orderID+"/status", r.Token, map[string]string{"status": "PICKED_UP"}, nil, nil) == 200 {
						j.pickedUp = true
					}
				} else if call("orders.status", "POST", "/api/orders/"+j.orderID+"/status", r.Token, map[string]string{"status": "DELIVERED"}, nil, nil) == 200 {
					delivered.Add(1)
					jobs = jobs[1:]
				}
			}
		}
		if time.Since(lastPing) >= 5*time.Second || len(jobs) > 0 && time.Since(lastPing) >= time.Second {
			call("riders.location", "POST", "/api/riders/"+r.ID+"/location", r.Token, map[string]float64{"lat": pos.Lat, "lng": pos.Lng}, nil, nil)
			lastPing = time.Now()
		}
		var offers struct {
			Offers []struct {
				OfferID string `json:"offer_id"`
				OrderID string `json:"order_id"`
			}
		}
		call("riders.offers", "GET", "/api/riders/"+r.ID+"/offers", r.Token, nil, nil, &offers)
		for _, of := range offers.Offers {
			var res struct {
				Order struct {
					ID      string
					RiderID *string `json:"rider_id"`
					Pickup  point
					Dropoff point
				}
			}
			if call("riders.accept", "POST", "/api/riders/"+r.ID+"/offers/"+of.OfferID+"/accept", r.Token, nil, nil, &res) != 200 {
				continue
			}
			if prev, dup := acceptedBy.LoadOrStore(of.OrderID, r.ID); dup && prev != r.ID {
				violations.Add(1)
				fmt.Printf("VIOLATION: order %s accepted by %s and %s\n", of.OrderID, prev, r.ID)
			}
			if res.Order.RiderID == nil || *res.Order.RiderID != r.ID {
				violations.Add(1)
				fmt.Printf("VIOLATION: accept of %s returned rider %v\n", of.OrderID, res.Order.RiderID)
			}
			jobs = append(jobs, job{orderID: of.OrderID, pickup: res.Order.Pickup, dropoff: res.Order.Dropoff})
			if len(jobs) > r.Capacity {
				violations.Add(1)
				fmt.Printf("VIOLATION: rider %s holds %d orders, capacity %d\n", r.ID, len(jobs), r.Capacity)
			}
			assigned.Add(1)
			if t, ok := readyAt.Load(of.OrderID); ok {
				latMu.Lock()
				assignLatency = append(assignLatency, time.Since(t.(time.Time)))
				latMu.Unlock()
			}
		}
	}
}

func report(elapsed time.Duration) {
	fmt.Printf("\n=== after %v ===\n", elapsed.Round(time.Second))
	fmt.Printf("orders placed %d, ready %d, assigned %d, delivered %d\n", placed.Load(), ready.Load(), assigned.Load(), delivered.Load())
	latMu.Lock()
	slices.Sort(assignLatency)
	if n := len(assignLatency); n > 0 {
		pct := func(p float64) time.Duration {
			return assignLatency[min(n-1, int(float64(n)*p))].Round(10 * time.Millisecond)
		}
		fmt.Printf("ready → accepted: p50 %v, p95 %v, max %v\n", pct(0.5), pct(0.95), assignLatency[n-1].Round(10*time.Millisecond))
		// Waits near the 30 s offer TTL mean an offer expired and moved on; spread-out waits mean a slow server or no free rider.
		var b [4]int
		for _, d := range assignLatency {
			switch {
			case d < 2*time.Second:
				b[0]++
			case d < 10*time.Second:
				b[1]++
			case d < 25*time.Second:
				b[2]++
			default:
				b[3]++
			}
		}
		fmt.Printf("  waits: <2s %d, 2-10s %d, 10-25s %d, ≥25s (an offer expired first) %d\n", b[0], b[1], b[2], b[3])
	}
	latMu.Unlock()
	var lines []string
	statusCounts.Range(func(k, v any) bool {
		lines = append(lines, fmt.Sprintf("  %-32s %d", k, v.(*atomic.Int64).Load()))
		return true
	})
	slices.Sort(lines)
	fmt.Println("HTTP responses:")
	for _, l := range lines {
		fmt.Println(l)
	}
	if v := violations.Load(); v > 0 {
		fmt.Printf("FAIL: %d violations\n", v)
		os.Exit(1)
	}
	fmt.Println("OK: no order accepted by two riders, no rider over capacity, replays returned the original order")
}

func scatter(p point, deg float64) point {
	return point{
		Lat: math.Max(-85, math.Min(85, p.Lat+(rand.Float64()*2-1)*deg)),
		Lng: p.Lng + (rand.Float64()*2-1)*deg,
	}
}

// moveToward steps up to m metres toward target (flat-earth approximation, fine at city scale).
func moveToward(p, target point, m float64) point {
	dy := (target.Lat - p.Lat) * 111_320
	dx := (target.Lng - p.Lng) * 111_320 * math.Cos(p.Lat*math.Pi/180)
	d := math.Hypot(dx, dy)
	if d <= m {
		return target
	}
	return point{p.Lat + dy/d*m/111_320, p.Lng + dx/d*m/(111_320*math.Cos(p.Lat*math.Pi/180))}
}
