package main

// Ranking in the gateway (design: docs/design-questions.md Q23-Q25). The 27 features are
// computed exactly as offline/backfill.py session_rows + its item-count join; the consistency
// check compares them value by value (debug_features).

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Feijia1231/realtime-rec-infra/serving/gateway/lgbm"
	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

// featureNames: every feature any ranker may use, in the backfill's column order.
var featureNames = []string{
	"hour", "weekday", "session_len",
	"s_clicks_30m", "s_carts_30m", "s_orders_30m", "s_distinct_aids_30m", "s_mean_gap_s_30m",
	"in_recent", "recent_rank", "views", "secs_since_view", "n_clicked", "n_carted", "n_ordered", "secs_since_buy",
	"covis_score", "covis_hits", "src_recent", "src_covis", "src_trending", "trend_rank", "gen_rank",
	"clicks_1h", "carts_1h", "orders_1h", "trend_score",
}

const (
	cartWeight  = 11.5 // streaming/features/item_features.py CART_WEIGHT
	orderWeight = 38.2 // ORDER_WEIGHT
)

var targets = [3]string{"clicks", "carts", "orders"}

var nan = math.NaN() // gen_rank absent: LightGBM's missing value

// rankSet: the three models of one arm, each with the positions of its features in featureNames.
type rankSet struct {
	models [3]*lgbm.Model
	idx    [3][]int
}

func loadRankSet(dir string) (*rankSet, error) {
	pos := make(map[string]int, len(featureNames))
	for i, f := range featureNames {
		pos[f] = i
	}
	rs := &rankSet{}
	for t, name := range targets {
		m, err := lgbm.Load(filepath.Join(dir, "lgbm_"+name+".txt"))
		if err != nil {
			return nil, err
		}
		for _, f := range m.Features {
			p, ok := pos[f]
			if !ok {
				return nil, fmt.Errorf("%s: feature %q unknown to the gateway", dir, f)
			}
			rs.idx[t] = append(rs.idx[t], p)
		}
		rs.models[t] = m
	}
	return rs, nil
}

// histStats: one aid's statistics over the session's last 100 events (backfill: views,
// last_seen, by_type, last_buy).
type histStats struct {
	views, lastSeen, lastBuy int64
	byType                   [3]int64
}

type rankInput struct {
	now, sessionLen, win int64
	sess                 *pb.SessionFeatures
	hist                 map[int64]*histStats
	recentRank           map[int64]int
	covisTop             map[int64]bool // co-visitation's full top list, before the quota cut
	trendRank            map[int64]int
}

func newRankInput(now, sessionLen, win int64, sess *pb.SessionFeatures, ev []histEvent,
	covisTop []covisCand, trending []*pb.Candidate) *rankInput {
	in := &rankInput{now: now, sessionLen: sessionLen, win: win, sess: sess,
		hist: map[int64]*histStats{}, recentRank: map[int64]int{},
		covisTop: make(map[int64]bool, len(covisTop)), trendRank: make(map[int64]int, len(trending))}
	for _, e := range ev { // oldest first: the last assignment is the most recent, as in the backfill
		h := in.hist[e.aid]
		if h == nil {
			h = &histStats{lastBuy: -1}
			in.hist[e.aid] = h
		}
		h.views++
		h.lastSeen = e.ts
		if e.typ >= 0 && e.typ < 3 {
			h.byType[e.typ]++
		}
		if e.typ != 0 {
			h.lastBuy = e.ts
		}
	}
	for i, a := range uniqueNewestFirst(sess.LastAids) {
		in.recentRank[a] = i
	}
	for _, c := range covisTop {
		in.covisTop[c.aid] = true
	}
	for i, t := range trending {
		if _, dup := in.trendRank[t.Aid]; !dup {
			in.trendRank[t.Aid] = i
		}
	}
	return in
}

type itemCounts struct{ clicks, carts, orders int64 }

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func secsSince(now, t int64) float64 {
	return float64(now-t) / 1000 // backfill: (now - t) / 1000, Python true division
}

// features fills x (len(featureNames)) for one candidate.
func (in *rankInput) features(c *pb.Candidate, ctx *pb.ContextFeatures, it itemCounts, x []float64) {
	s := in.sess
	rr, inRecent := in.recentRank[c.Aid]
	if !inRecent {
		rr = -1
	}
	tr, inTrend := in.trendRank[c.Aid]
	if !inTrend {
		tr = -1
	}
	views, secsView, secsBuy := 0.0, -1.0, -1.0
	var bt [3]int64
	if h := in.hist[c.Aid]; h != nil {
		views, secsView, bt = float64(h.views), secsSince(in.now, h.lastSeen), h.byType
		if h.lastBuy >= 0 {
			secsBuy = secsSince(in.now, h.lastBuy)
		}
	}
	gen := nan
	if c.GenRank != nil {
		gen = float64(*c.GenRank)
	}
	cl, ca, or := float64(it.clicks), float64(it.carts), float64(it.orders)
	copy(x, []float64{
		float64(ctx.Hour), float64(ctx.Weekday), float64(in.sessionLen),
		float64(s.Clicks_30M), float64(s.Carts_30M), float64(s.Orders_30M), float64(s.DistinctAids_30M), s.MeanGapS_30M,
		b2f(inRecent), float64(rr), views, secsView, float64(bt[0]), float64(bt[1]), float64(bt[2]), secsBuy,
		c.CovisScore, float64(c.CovisHits), b2f(inRecent), b2f(in.covisTop[c.Aid]), b2f(inTrend), float64(tr), gen,
		cl, ca, or,
		// float64(...) on each step: no fused multiply-add, same two roundings as Polars
		float64(float64(cl+float64(cartWeight*ca)) + float64(orderWeight*or)),
	})
}

// readItems: the last closed hour's counts for every candidate, one pipelined round trip.
// item:{aid} keeps two windows (Q24); the one with win_end == win is used, else zeros (as
// the backfill's left join with fill_null(0)).
func readItems(ctx context.Context, rdb *redis.Client, aids []int64, win int64) ([]itemCounts, error) {
	pipe := rdb.Pipeline()
	cmds := make([]*redis.SliceCmd, len(aids))
	for i, a := range aids {
		cmds[i] = pipe.HMGet(ctx, "item:"+strconv.FormatInt(a, 10),
			"win_end", "clicks_1h", "carts_1h", "orders_1h", "p_win_end", "p_clicks_1h", "p_carts_1h", "p_orders_1h")
	}
	t0 := time.Now()
	_, err := pipe.Exec(ctx)
	observeRedis("hmget_items", t0, err)
	if err != nil && err != redis.Nil {
		return nil, err
	}
	w := strconv.FormatInt(win, 10)
	out := make([]itemCounts, len(aids))
	for i, c := range cmds {
		v := c.Val()
		for off := 0; off <= 4; off += 4 { // newest window, then the one before
			if s, ok := v[off].(string); ok && s == w {
				out[i] = itemCounts{atoi(v[off+1]), atoi(v[off+2]), atoi(v[off+3])}
				break
			}
		}
	}
	return out, nil
}

func atoi(v any) int64 {
	s, _ := v.(string)
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

// rank scores every candidate with the three models and returns the ranked aid lists.
// x holds each candidate's features (featureNames order) when debug is set.
func (rs *rankSet) rank(in *rankInput, ctxF *pb.ContextFeatures, cands []*pb.Candidate, items []itemCounts,
	top int, debug bool) [3][]int64 {
	x := make([]float64, len(featureNames))
	row := make([]float64, 0, len(featureNames))
	for i, c := range cands {
		in.features(c, ctxF, items[i], x)
		var sc [3]float64
		for t := range targets {
			row = row[:0]
			for _, p := range rs.idx[t] {
				row = append(row, x[p])
			}
			sc[t] = rs.models[t].Predict(row)
		}
		c.ScoreClicks, c.ScoreCarts, c.ScoreOrders = sc[0], sc[1], sc[2]
		if debug {
			c.Features = append([]float64(nil), x...)
		}
	}
	var out [3][]int64
	for t := range targets {
		order := make([]int, len(cands))
		for i := range order {
			order[i] = i
		}
		score := func(i int) float64 {
			return [3]float64{cands[i].ScoreClicks, cands[i].ScoreCarts, cands[i].ScoreOrders}[t]
		}
		sort.SliceStable(order, func(a, b int) bool { return score(order[a]) > score(order[b]) }) // ties: merge order
		n := min(top, len(order))
		out[t] = make([]int64, n)
		for i := 0; i < n; i++ {
			out[t][i] = cands[order[i]].Aid
		}
	}
	return out
}
