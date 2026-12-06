package main

// In-memory trending lists per hourly window, plus the last good list as the fallback
// when Redis fails (design: docs/design-questions.md Q11).

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

var errBreakerOpen = errors.New("breaker open")

type trendingEntry struct {
	items   []*pb.Candidate
	fetched time.Time
}

type trendingCache struct {
	rdb        *redis.Client
	br         *breaker
	n          int           // how many to read per window (top n)
	ttl        time.Duration // re-read a window after this: late events can still change it
	timeout    time.Duration // budget of the one shared Redis read
	maxWindows int           // replays touch many windows; keep memory bounded
	sf         singleflight.Group

	mu          sync.Mutex
	entries     map[int64]*trendingEntry
	lastGood    []*pb.Candidate // most recent successful non-empty read
	lastGoodWin int64
}

func newTrendingCache(rdb *redis.Client, br *breaker, n int, ttl, timeout time.Duration) *trendingCache {
	return &trendingCache{rdb: rdb, br: br, n: n, ttl: ttl, timeout: timeout, maxWindows: 48,
		entries: map[int64]*trendingEntry{}}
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

	// Cache miss or expired. Concurrent requests for the same window share ONE Redis
	// read (singleflight): no stampede when an entry expires while Redis is slow.
	ch := c.sf.DoChan(strconv.FormatInt(winEnd, 10), func() (any, error) { return c.fetch(winEnd) })
	var err error
	select {
	case res := <-ch:
		if res.Err == nil {
			return res.Val.([]*pb.Candidate), winEnd, ""
		}
		err = res.Err
	case <-ctx.Done(): // this request's budget ran out while waiting for the shared read
		err = ctx.Err()
	}

	switch {
	case errors.Is(err, errBreakerOpen):
		reason = "trending_breaker_open"
	case errors.Is(err, redis.Nil):
		reason = "trending_missing" // Redis answered, but this window has no list (yet)
	default:
		reason = "trending_" + redisErrKind(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e != nil { // an expired copy of the same window beats a different window
		return e.items, winEnd, reason
	}
	return c.lastGood, c.lastGoodWin, reason
}

// fetch runs once per window at a time (inside singleflight). It has its own budget, so
// a request that already spent most of its budget can't make the shared read fail for others.
func (c *trendingCache) fetch(winEnd int64) ([]*pb.Candidate, error) {
	ok, gen := c.br.allow()
	if !ok {
		return nil, errBreakerOpen
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	t0 := time.Now()
	zs, err := c.rdb.ZRevRangeWithScores(ctx, fmt.Sprintf("trending:%d", winEnd), 0, int64(c.n-1)).Result()
	observeRedis("zrevrange", t0, err)
	c.br.record(gen, isFailure(err))
	if err != nil {
		return nil, err
	}
	if len(zs) == 0 {
		return nil, redis.Nil
	}
	items := make([]*pb.Candidate, 0, len(zs))
	for _, z := range zs {
		aid, _ := strconv.ParseInt(z.Member.(string), 10, 64)
		items = append(items, &pb.Candidate{Aid: aid, Source: pb.Source_SOURCE_TRENDING,
			Sources: []pb.Source{pb.Source_SOURCE_TRENDING}, Score: z.Score})
	}
	c.mu.Lock()
	c.put(winEnd, items)
	if winEnd >= c.lastGoodWin {
		c.lastGood, c.lastGoodWin = items, winEnd
	}
	c.mu.Unlock()
	return items, nil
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
