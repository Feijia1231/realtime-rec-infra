package main

// In-memory trending lists per hourly window, plus the last good list as the fallback
// when Redis fails (design: docs/design-questions.md Q11).

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

type trendingEntry struct {
	items   []*pb.Candidate
	fetched time.Time
}

type trendingCache struct {
	rdb        *redis.Client
	n          int           // how many to read per window (top n)
	ttl        time.Duration // re-read a window after this: late events can still change it
	maxWindows int           // replays touch many windows; keep memory bounded

	mu          sync.Mutex
	entries     map[int64]*trendingEntry
	lastGood    []*pb.Candidate // most recent successful non-empty read
	lastGoodWin int64
}

func newTrendingCache(rdb *redis.Client, n int, ttl time.Duration) *trendingCache {
	return &trendingCache{rdb: rdb, n: n, ttl: ttl, maxWindows: 48, entries: map[int64]*trendingEntry{}}
}

// get returns the top-n list for winEnd and the window it actually came from.
// reason is "" on a normal read, otherwise why a fallback list was used.
func (c *trendingCache) get(ctx context.Context, winEnd int64) (items []*pb.Candidate, from int64, reason string) {
	c.mu.Lock()
	e := c.entries[winEnd]
	c.mu.Unlock()
	if e != nil && time.Since(e.fetched) < c.ttl {
		return e.items, winEnd, ""
	}

	t0 := time.Now()
	zs, err := c.rdb.ZRevRangeWithScores(ctx, fmt.Sprintf("trending:%d", winEnd), 0, int64(c.n-1)).Result()
	observeRedis("zrevrange", t0, err)

	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil && len(zs) > 0 {
		items = make([]*pb.Candidate, 0, len(zs))
		for _, z := range zs {
			aid, _ := strconv.ParseInt(z.Member.(string), 10, 64)
			items = append(items, &pb.Candidate{Aid: aid, Source: pb.Source_SOURCE_TRENDING, Score: z.Score})
		}
		c.put(winEnd, items)
		if winEnd >= c.lastGoodWin {
			c.lastGood, c.lastGoodWin = items, winEnd
		}
		return items, winEnd, ""
	}

	reason = "trending_missing" // Redis answered, but this window has no list (yet)
	if err != nil {
		reason = "trending_" + redisErrKind(err)
	}
	if e != nil { // an expired copy of the same window beats a different window
		return e.items, winEnd, reason
	}
	return c.lastGood, c.lastGoodWin, reason
}

func (c *trendingCache) put(winEnd int64, items []*pb.Candidate) {
	c.entries[winEnd] = &trendingEntry{items: items, fetched: time.Now()}
	if len(c.entries) <= c.maxWindows {
		return
	}
	var oldest int64 = -1
	for w := range c.entries { // evict the earliest window
		if oldest == -1 || w < oldest {
			oldest = w
		}
	}
	delete(c.entries, oldest)
}
