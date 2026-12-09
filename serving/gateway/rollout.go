package main

// Percentage rollout of the generative channel (design: docs/design-questions.md Q29).
//
// Redis key `flag:gen_pct` = 0..100. A session is in the treatment arm when
// fnv32a(salt + session_id) % 100 < pct: the same session stays in its arm while pct is
// unchanged and stays in treatment as pct grows (buckets below the old pct stay below the
// new one). The rollout controller (cmd/rollout) moves pct and sets it to 0 to roll back.

import (
	"context"
	"hash/fnv"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const armSalt = "gen_v1:" // a new experiment gets a new salt: independent buckets

// armBucket: the session's fixed position 0..99 for this experiment.
func armBucket(sid int64) uint32 {
	h := fnv.New32a()
	h.Write([]byte(armSalt))
	h.Write([]byte(strconv.FormatInt(sid, 10)))
	return h.Sum32() % 100
}

func armOf(sid int64, pct int) string {
	if armBucket(sid) < uint32(pct) {
		return "treatment"
	}
	return "control"
}

// flagStore caches the rollout percentage for `refresh`. Without a key name there is no
// rollout and the generative channel is on for everyone (behaviour before Q29). With a key
// name, a missing key or a Redis error before the first read means 0: fail closed (control);
// after a successful read, errors keep the last known value.
type flagStore struct {
	rdb     *redis.Client
	key     string
	refresh time.Duration

	mu      sync.Mutex
	pct     int
	fetched time.Time
}

func (f *flagStore) get(ctx context.Context) int {
	if f == nil || f.key == "" {
		return 100
	}
	f.mu.Lock()
	pct, fresh := f.pct, time.Since(f.fetched) < f.refresh
	f.mu.Unlock()
	if fresh {
		return pct
	}
	t0 := time.Now()
	v, err := f.rdb.Get(ctx, f.key).Int()
	observeRedis("get_flag", t0, err)
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case err == nil:
		f.pct = min(max(v, 0), 100)
	case err == redis.Nil:
		f.pct = 0
	default: // keep the last value; retry after `refresh`
	}
	f.fetched = time.Now()
	return f.pct
}
