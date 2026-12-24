// Package riders ingests rider location pings into Redis and takes silent riders offline.
//
// Keys: riders:geo (GEO set of online riders) and riders:seen (sorted set, score = last ping, unix seconds).
// A ping never touches Postgres unless the rider was offline, so 5-second pings from thousands of riders
// cost O(log N) in-memory writes each.
package riders

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const (
	geoKey  = "riders:geo"
	seenKey = "riders:seen"
)

// Channel is the pub/sub channel carrying a rider's pings as {"lat":…,"lng":…}.
func Channel(riderID string) string { return "rider:" + riderID }

type Store struct {
	rdb        *redis.Client
	db         *pgxpool.Pool
	offlineTTL time.Duration
	now        func() time.Time
}

func NewStore(rdb *redis.Client, db *pgxpool.Pool, offlineTTL time.Duration) *Store {
	return &Store{rdb: rdb, db: db, offlineTTL: offlineTTL, now: time.Now}
}

// Ping records a rider's position. A rider coming back online is also marked online in Postgres.
func (s *Store) Ping(ctx context.Context, id string, lat, lng float64) error {
	var added *redis.IntCmd
	_, err := s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.GeoAdd(ctx, geoKey, &redis.GeoLocation{Name: id, Longitude: lng, Latitude: lat})
		added = p.ZAdd(ctx, seenKey, redis.Z{Score: float64(s.now().Unix()), Member: id})
		// Live trackers of this rider's orders listen here. O(subscribers); nobody listening costs ~nothing.
		p.Publish(ctx, Channel(id), fmt.Sprintf(`{"lat":%f,"lng":%f}`, lat, lng))
		return nil
	})
	if err != nil {
		return err
	}
	if added.Val() == 1 { // new in riders:seen: was offline
		_, err = s.db.Exec(ctx, `UPDATE riders SET online = true, last_seen_at = $2 WHERE id = $1`, id, s.now())
	}
	return err
}

type Nearby struct {
	ID        string
	DistanceM float64
}

// Near returns online riders within radiusM of a point, nearest first.
// Riders silent longer than the offline TTL are dropped even if the sweeper hasn't run yet.
func (s *Store) Near(ctx context.Context, lat, lng, radiusM float64, count int) ([]Nearby, error) {
	locs, err := s.rdb.GeoSearchLocation(ctx, geoKey, &redis.GeoSearchLocationQuery{
		GeoSearchQuery: redis.GeoSearchQuery{Longitude: lng, Latitude: lat, Radius: radiusM, RadiusUnit: "m", Sort: "ASC", Count: count},
		WithDist:       true,
	}).Result()
	if err != nil || len(locs) == 0 {
		return nil, err
	}
	ids := make([]string, len(locs))
	for i, l := range locs {
		ids[i] = l.Name
	}
	seen, err := s.rdb.ZMScore(ctx, seenKey, ids...).Result()
	if err != nil {
		return nil, err
	}
	cutoff := float64(s.now().Add(-s.offlineTTL).Unix())
	out := make([]Nearby, 0, len(locs))
	for i, l := range locs {
		if seen[i] >= cutoff {
			out = append(out, Nearby{ID: l.Name, DistanceM: l.Dist})
		}
	}
	return out, nil
}

// Position returns a rider's last known position, ok=false if offline.
func (s *Store) Position(ctx context.Context, id string) (lat, lng float64, ok bool, err error) {
	pos, err := s.rdb.GeoPos(ctx, geoKey, id).Result()
	if err != nil || len(pos) == 0 || pos[0] == nil {
		return 0, 0, false, err
	}
	return pos[0].Latitude, pos[0].Longitude, true, nil
}

// sweep atomically removes riders whose last ping is at or before the cutoff, so a ping that lands
// mid-sweep can't be lost. At most 1000 per call; the loop runs again in 5 s.
var sweep = redis.NewScript(`
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1000)
if #ids > 0 then
  redis.call('ZREM', KEYS[1], unpack(ids))
  redis.call('ZREM', KEYS[2], unpack(ids))
end
return ids`)

// Sweep takes riders silent for the offline TTL offline and returns their ids.
func (s *Store) Sweep(ctx context.Context) ([]string, error) {
	cutoffTime := s.now().Add(-s.offlineTTL)
	cutoff := cutoffTime.Unix() - 1 // strictly older than the TTL
	ids, err := sweep.Run(ctx, s.rdb, []string{seenKey, geoKey}, strconv.FormatInt(cutoff, 10)).StringSlice()
	if err != nil || len(ids) == 0 {
		return ids, err
	}
	// The last_seen_at guard skips a rider whose ping re-marked them online while we swept.
	_, err = s.db.Exec(ctx, `UPDATE riders SET online = false
		WHERE id = ANY($1::uuid[]) AND (last_seen_at IS NULL OR last_seen_at < $2)`, ids, cutoffTime)
	return ids, err
}

// RunSweeper sweeps every interval until ctx is done.
func (s *Store) RunSweeper(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if ids, err := s.Sweep(ctx); err != nil {
				slog.Error("rider sweep", "err", err)
			} else if len(ids) > 0 {
				slog.Info("riders went offline", "count", len(ids))
			}
		}
	}
}
