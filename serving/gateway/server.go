package main

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

type server struct {
	pb.UnimplementedRecommenderServer
	rdb          *redis.Client
	trending     *trendingCache
	redisTimeout time.Duration // one budget for all Redis calls of a request
	defaultK     int
}

func (s *server) Recommend(ctx context.Context, req *pb.RecommendRequest) (*pb.RecommendResponse, error) {
	t0 := time.Now()
	now := req.RequestTs // Q11: the request's own time (evaluation replays) ...
	if now == 0 {
		now = t0.UnixMilli() // ... or the wall clock (live traffic)
	}
	k := int(req.K)
	if k <= 0 {
		k = s.defaultK
	}
	var reasons []string

	rctx, cancel := context.WithTimeout(ctx, s.redisTimeout)
	defer cancel()

	// 1. Session features. On any Redis failure: serve it as a new session.
	h, err := s.rdb.HGetAll(rctx, "sess:"+strconv.FormatInt(req.SessionId, 10)).Result()
	observeRedis("hgetall", t0, err)
	var sess *pb.SessionFeatures
	switch {
	case err != nil:
		sess = sessionFromHash(nil, now)
		reasons = append(reasons, "session_"+redisErrKind(err))
		sessions.WithLabelValues("error").Inc()
	default:
		sess = sessionFromHash(h, now)
		state := "active"
		switch {
		case !sess.Found:
			state = "missing"
		case fromFuture(sess, now):
			// Redis is ahead of this request's time: don't leak future events.
			sess = sessionFromHash(nil, now)
			state = "future"
			reasons = append(reasons, "session_from_future")
		case sess.Idle:
			state = "idle"
		}
		sessions.WithLabelValues(state).Inc()
	}

	// 2. Trending of the last closed hour; in-memory fallback inside the cache.
	win := lastClosedWindowEnd(now)
	trend, from, reason := s.trending.get(rctx, win)
	if reason != "" {
		reasons = append(reasons, reason)
	}

	resp := &pb.RecommendResponse{
		Candidates:      merge(sess.LastAids, trend, k),
		Session:         sess,
		Context:         contextFeatures(now),
		NowTs:           now,
		TrendingWinEnd:  from,
		Degraded:        len(reasons) > 0,
		DegradedReasons: reasons,
	}
	outcome := "ok"
	if resp.Degraded {
		outcome = "degraded"
		for _, r := range reasons {
			degraded.WithLabelValues(r).Inc()
		}
	}
	requests.WithLabelValues(outcome).Inc()
	latency.Observe(time.Since(t0).Seconds())
	return resp, nil
}
