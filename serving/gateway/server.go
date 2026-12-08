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
	br           *breaker // shared with the trending cache: one Redis, one health state
	trending     *trendingCache
	covis        *covisStore
	genQuota     int           // generative slots taken from co-visitation when the list is used (Q20)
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
	var sess *pb.SessionFeatures
	var h, gh map[string]string
	var err error
	sessOK := false
	allowed, brGen := s.br.allow()
	if allowed {
		// session features and the generative list in one round trip
		sid := strconv.FormatInt(req.SessionId, 10)
		pipe := s.rdb.Pipeline()
		hc := pipe.HGetAll(rctx, "sess:"+sid)
		gc := pipe.HGetAll(rctx, "gen:"+sid)
		_, err = pipe.Exec(rctx)
		observeRedis("hgetall2", t0, err)
		s.br.record(brGen, isFailure(err))
		if err == nil {
			h, gh = hc.Val(), gc.Val()
		}
	}
	switch {
	case !allowed: // breaker open: Redis is known to be down, don't wait for it
		sess = sessionFromHash(nil, now)
		reasons = append(reasons, "session_breaker_open")
		sessions.WithLabelValues("breaker_open").Inc()
	case err != nil:
		sess = sessionFromHash(nil, now)
		reasons = append(reasons, "session_"+redisErrKind(err))
		sessions.WithLabelValues("error").Inc()
	default:
		sess = sessionFromHash(h, now)
		sessOK = true
		state := "active"
		switch {
		case !sess.Found:
			state = "missing"
		case fromFuture(sess, now):
			// Redis is ahead of this request's time: don't leak future events.
			sess = sessionFromHash(nil, now)
			sessOK = false
			state = "future"
			reasons = append(reasons, "session_from_future")
		case sess.Idle:
			state = "idle"
		}
		sessions.WithLabelValues(state).Inc()
	}

	// 2. Generative list (Q21): used only if it is at least as new as the session features.
	gl := parseGen(gh)
	sessVersion := int64(-1)
	if sess.Found {
		sessVersion = num(h, "version")
	}
	genSt := genStatus(sessOK, sess.Found, sessVersion, gl)
	if !allowed || err != nil {
		genSt = "error"
	}
	genRequests.WithLabelValues(genSt).Inc()
	var genAids []int64
	genVersion := int64(-1)
	if gl != nil {
		genVersion = gl.version
	}
	covisSlots := s.covis.nOut
	if genSt == "used" {
		genAids = gl.aids
		q := min(s.genQuota, covisSlots)
		covisSlots -= q // Q20: the quota comes out of co-visitation's slots
	}

	// 3. Co-visitation neighbours of the recent aids (Q22); without it: recent + trending.
	cv, covisAll, covisVer, covisReason := s.covis.get(rctx, sess.LastAids)
	if len(cv) > covisSlots {
		cv = cv[:covisSlots]
	}
	if covisReason != "" {
		reasons = append(reasons, covisReason)
	}

	// 4. Trending of the last closed hour; in-memory fallback inside the cache.
	win := lastClosedWindowEnd(now)
	trend, from, reason := s.trending.get(rctx, win)
	if reason != "" {
		reasons = append(reasons, reason)
	}

	var genQ []int64
	if genAids != nil {
		genQ = genAids[:min(s.genQuota, len(genAids))]
	}
	cands := merge(channels{recent: sess.LastAids, covis: cv, gen: genQ, trending: trend}, k)
	annotate(cands, covisAll, genAids)
	resp := &pb.RecommendResponse{
		Candidates:      cands,
		Session:         sess,
		Context:         contextFeatures(now),
		NowTs:           now,
		TrendingWinEnd:  from,
		CovisVersion:    covisVer,
		GenStatus:       genSt,
		GenVersion:      genVersion,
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
