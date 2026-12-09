package main

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

type server struct {
	pb.UnimplementedRecommenderServer
	rdb          *redis.Client
	br           *breaker // shared with the trending cache: one Redis, one health state
	trending     *trendingCache
	covis        *covisStore
	genQuota     int           // generative slots taken from co-visitation when the list is used (Q20)
	rankBase     *rankSet      // baseline models (no gen_rank); nil: no ranking
	rankGen      *rankSet      // arm B models, used when gen_status is "used"
	rankTop      int           // length of each ranked list
	redisTimeout time.Duration // one budget for all Redis calls of a request
	flag         *flagStore    // Q29: rollout percentage of the generative channel
	treatDelay   time.Duration // Q29 experiment only: extra latency on the treatment path ("bad version")
	version      string        // Q30: reported in every response
	extraLatency time.Duration // Q30 experiment only: extra latency on every request (slow canary)
	defaultK     int
}

func (s *server) Recommend(ctx context.Context, req *pb.RecommendRequest) (resp *pb.RecommendResponse, err error) {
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

	// Q29: the session's arm. A panic on either path is counted as that arm's error (the
	// controller sees it) and returned as Internal instead of killing the process.
	arm := armOf(req.SessionId, s.flag.get(rctx))
	defer func() {
		if r := recover(); r != nil {
			armRequests.WithLabelValues(arm, "error").Inc()
			resp, err = nil, status.Error(codes.Internal, fmt.Sprint("panic: ", r))
		}
	}()

	// 1. Session features. On any Redis failure: serve it as a new session.
	var sess *pb.SessionFeatures
	var h, gh map[string]string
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

	stage("session", t0)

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
	if arm == "control" {
		genSt = "control" // the list may exist; this arm does not use it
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
	tc := time.Now()
	cvTop, covisAll, covisVer, covisReason := s.covis.get(rctx, sess.LastAids)
	stage("covis", tc)
	cv := cvTop
	if len(cv) > covisSlots {
		cv = cv[:covisSlots]
	}
	if covisReason != "" {
		reasons = append(reasons, covisReason)
	}

	// 4. Trending of the last closed hour; in-memory fallback inside the cache.
	win := lastClosedWindowEnd(now)
	tt := time.Now()
	trend, from, reason := s.trending.get(rctx, win)
	stage("trending", tt)
	if reason != "" {
		reasons = append(reasons, reason)
	}

	var genQ []int64
	if genAids != nil {
		genQ = genAids[:min(s.genQuota, len(genAids))]
	}
	cands := merge(channels{recent: sess.LastAids, covis: cv, gen: genQ, trending: trend}, k)
	annotate(cands, covisAll, genAids)
	ctxF := contextFeatures(now)

	// 5. Ranking (Q25): three models; arm B's when the generative list is used, else baseline.
	// Needs the 100-event history (Q23) and the last closed hour's item counts (Q24); if either
	// is unavailable the candidates stay in merge order (degraded), never ranked on guessed zeros.
	ranker := "none"
	var ranked [3][]int64
	rs := s.rankBase
	if genSt == "used" {
		rs = s.rankGen
	}
	evRaw, hasEv := h["ev"]
	switch {
	case rs == nil || len(cands) == 0:
	case sess.Found && !hasEv:
		reasons = append(reasons, "rank_no_history") // key written before Q23
	default:
		ti := time.Now()
		items, ierr := s.readItemCounts(rctx, cands, win)
		stage("items", ti)
		if ierr != nil {
			reasons = append(reasons, ierr.Error())
			break
		}
		sessionLen := int64(0)
		if sess.Found {
			sessionLen = sessVersion + 1 // seq is the 0-based position in the session (Q23)
		}
		in := newRankInput(now, sessionLen, win, sess, parseEvents(evRaw), cvTop, trend)
		tr := time.Now()
		ranked = rs.rank(in, ctxF, cands, items, s.rankTop, req.DebugFeatures)
		stage("rank", tr) // features + 3 models x all candidates
		ranker = "base"
		if rs == s.rankGen {
			ranker = "gen"
		}
	}
	if arm == "treatment" && s.treatDelay > 0 {
		time.Sleep(s.treatDelay)
	}
	if s.extraLatency > 0 {
		time.Sleep(s.extraLatency)
	}
	if ranker == "none" {
		for t := range ranked {
			for i := 0; i < min(s.rankTop, len(cands)); i++ {
				ranked[t] = append(ranked[t], cands[i].Aid)
			}
		}
	}
	rankRequests.WithLabelValues(ranker).Inc()

	resp = &pb.RecommendResponse{
		Candidates:      cands,
		Session:         sess,
		Context:         ctxF,
		NowTs:           now,
		TrendingWinEnd:  from,
		CovisVersion:    covisVer,
		GenStatus:       genSt,
		GenVersion:      genVersion,
		Ranker:          ranker,
		Arm:             arm,
		Version:         s.version,
		RankedClicks:    ranked[0],
		RankedCarts:     ranked[1],
		RankedOrders:    ranked[2],
		Degraded:        len(reasons) > 0,
		DegradedReasons: reasons,
	}
	if req.DebugFeatures && ranker != "none" {
		resp.FeatureNames = featureNames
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
	armRequests.WithLabelValues(arm, outcome).Inc()
	armLatency.WithLabelValues(arm).Observe(time.Since(t0).Seconds())
	return resp, nil
}

// readItemCounts reads the candidates' hourly counts behind the shared breaker. On failure the
// error text is the degradation reason.
func (s *server) readItemCounts(ctx context.Context, cands []*pb.Candidate, win int64) ([]itemCounts, error) {
	ok, gen := s.br.allow()
	if !ok {
		return nil, errors.New("rank_breaker_open")
	}
	aids := make([]int64, len(cands))
	for i, c := range cands {
		aids[i] = c.Aid
	}
	items, err := readItems(ctx, s.rdb, aids, win)
	s.br.record(gen, isFailure(err))
	if err != nil {
		return nil, errors.New("rank_items_" + redisErrKind(err))
	}
	return items, nil
}
