package main

// Co-visitation retrieval in the gateway (design: docs/design-questions.md Q10, Q22).
//
// Redis: covis:current = version; covis:{version}:{aid} = neighbours best first, packed
// little-endian (int32 aid, uint32 count) per neighbour (tools/load_covis.py).
// Scoring must match eval/recall.py covis_scores bit for bit (the consistency check compares
// lists and scores exactly): same float64 operations, in the same order.

import (
	"context"
	"encoding/binary"
	"errors"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const recentSlots = 20 // recency weight falls from 1.0 (newest) to 0.1 (20th): eval/recall.py recency_weight

type neighbours struct {
	aids   []int64
	scores []float64 // co-visitation counts as float64, best first
}

type covisCand struct {
	aid   int64
	score float64
	hits  int32
}

// uniqueNewestFirst: last_aids is oldest first and may repeat; the channel uses each aid
// once, at its most recent position (eval/recall.py recent_channel).
func uniqueNewestFirst(lastAids []int64) []int64 {
	out := make([]int64, 0, len(lastAids))
	seen := make(map[int64]bool, len(lastAids))
	for i := len(lastAids) - 1; i >= 0; i-- {
		if a := lastAids[i]; !seen[a] {
			seen[a] = true
			out = append(out, a)
		}
	}
	return out
}

func recencyWeight(i int) float64 {
	return 1.0 - 0.9*float64(i)/float64(recentSlots-1)
}

// covisScores: nbs[i] belongs to recent[i] (nil: the aid has no neighbours). Returns the
// top nOut by score, ties by smaller aid, and every scored aid (ranker features use the
// score of any candidate, whichever channel brought it: offline/backfill.py).
func covisScores(recent []int64, nbs []*neighbours, nOut int) ([]covisCand, map[int64]*covisCand) {
	acc := map[int64]*covisCand{}
	for i := range recent {
		nb := nbs[i]
		if nb == nil || len(nb.aids) == 0 {
			continue
		}
		top := 1.0
		if nb.scores[0] > 0 {
			top = nb.scores[0]
		}
		rw := recencyWeight(i)
		for j, b := range nb.aids {
			// float64(...) forces rounding here: Go may fuse a*b+c into one FMA on arm64,
			// which rounds once and would differ from Python's two roundings.
			add := float64(float64(rw*nb.scores[j]) / top)
			c := acc[b]
			if c == nil {
				c = &covisCand{aid: b}
				acc[b] = c
			}
			c.score = float64(c.score + add)
			c.hits++
		}
	}
	out := make([]covisCand, 0, len(acc))
	for _, c := range acc {
		out = append(out, *c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].score != out[j].score {
			return out[i].score > out[j].score
		}
		return out[i].aid < out[j].aid
	})
	if len(out) > nOut {
		out = out[:nOut]
	}
	return out, acc
}

func unpackNeighbours(v string) *neighbours {
	n := len(v) / 8
	nb := &neighbours{aids: make([]int64, n), scores: make([]float64, n)}
	b := []byte(v)
	for i := 0; i < n; i++ {
		nb.aids[i] = int64(int32(binary.LittleEndian.Uint32(b[8*i:])))
		nb.scores[i] = float64(binary.LittleEndian.Uint32(b[8*i+4:]))
	}
	return nb
}

var errNoCovisVersion = errors.New("no covis:current")

// covisStore caches the version pointer for `refresh`: every request uses one version for
// all its keys; replicas may differ for up to `refresh` after a switch (Q22), and every
// response says which version it used.
type covisStore struct {
	rdb     *redis.Client
	br      *breaker
	refresh time.Duration
	nOut    int

	mu      sync.Mutex
	version string
	fetched time.Time
}

func (c *covisStore) currentVersion(ctx context.Context) (string, error) {
	c.mu.Lock()
	v, fresh := c.version, time.Since(c.fetched) < c.refresh
	c.mu.Unlock()
	if v != "" && fresh {
		return v, nil
	}
	t0 := time.Now()
	nv, err := c.rdb.Get(ctx, "covis:current").Result()
	observeRedis("get", t0, err)
	if err != nil {
		if v != "" && !errors.Is(err, redis.Nil) {
			return v, nil // keep serving the version we know; try again next request
		}
		if errors.Is(err, redis.Nil) {
			return "", errNoCovisVersion
		}
		return "", err
	}
	c.mu.Lock()
	c.version, c.fetched = nv, time.Now()
	c.mu.Unlock()
	return nv, nil
}

// get: candidates for the session's last_aids, all scores, the version used, and a
// degradation reason ("" if none). On any failure the request goes on without co-visitation.
func (c *covisStore) get(ctx context.Context, lastAids []int64) ([]covisCand, map[int64]*covisCand, string, string) {
	recent := uniqueNewestFirst(lastAids)
	if len(recent) == 0 {
		return nil, nil, "", ""
	}
	ok, gen := c.br.allow()
	if !ok {
		return nil, nil, "", "covis_breaker_open"
	}
	ver, err := c.currentVersion(ctx)
	if err != nil {
		c.br.record(gen, isFailure(err))
		if errors.Is(err, errNoCovisVersion) {
			return nil, nil, "", "covis_missing_version"
		}
		return nil, nil, "", "covis_" + redisErrKind(err)
	}
	keys := make([]string, len(recent))
	for i, a := range recent {
		keys[i] = "covis:" + ver + ":" + strconv.FormatInt(a, 10)
	}
	t0 := time.Now()
	vals, err := c.rdb.MGet(ctx, keys...).Result()
	observeRedis("mget", t0, err)
	c.br.record(gen, isFailure(err))
	if err != nil {
		return nil, nil, ver, "covis_" + redisErrKind(err)
	}
	nbs := make([]*neighbours, len(recent))
	for i, v := range vals {
		if s, ok := v.(string); ok {
			nbs[i] = unpackNeighbours(s)
		}
	}
	list, all := covisScores(recent, nbs, c.nOut)
	return list, all, ver, ""
}
