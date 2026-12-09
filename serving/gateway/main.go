// Command gateway is the recommendation gateway: session, co-visitation and trending retrieval
// from Redis, request-time context features, fallbacks and Prometheus metrics.
//
//	go run . -redis-addr localhost:6379
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

func main() {
	addr := flag.String("addr", ":50051", "gRPC listen address")
	metricsAddr := flag.String("metrics-addr", ":9102", "HTTP address for /metrics")
	redisAddr := flag.String("redis-addr", "localhost:6379", "Redis address")
	redisDB := flag.Int("redis-db", 0, "Redis db")
	// Q11: 5 ms was enough on an idle machine (HGETALL 5004/5005 <= 3.2 ms) but under 16+
	// concurrent requests with the CPU saturated, 98 calls exceeded it and opened the breaker.
	// 10 ms; the breaker bounds the cost of a dead Redis anyway.
	redisTimeout := flag.Duration("redis-timeout", 10*time.Millisecond, "budget for all Redis calls of one request")
	k := flag.Int("k", 100, "default number of candidates")
	trendingN := flag.Int("trending-n", 200, "top-n trending items read per window")
	trendingTTL := flag.Duration("trending-ttl", 30*time.Second, "re-read a cached trending window after this")
	// A new connection can't be opened inside the budget under load: 64 simultaneous connects
	// through Docker Desktop's port forwarding took p50 12.6 ms (60 of 64 over 10 ms), so a cold
	// pool fails, never grows, and keeps failing. Open them up front.
	minIdle := flag.Int("redis-min-idle", 64, "Redis connections to open at startup and keep idle")
	covisN := flag.Int("covis-n", 200, "co-visitation candidates per request (Q20: 200 - quota)")
	covisRefresh := flag.Duration("covis-refresh", 5*time.Second, "re-read covis:current after this (Q22)")
	genQuota := flag.Int("gen-quota", 100, "generative candidates per request when the list is used (Q20)")
	rankBase := flag.String("rank-base", "../../data/models/baseh100", "baseline ranker models (lgbm_{clicks,carts,orders}.txt); empty: no ranking")
	rankGen := flag.String("rank-gen", "../../data/models/genBh100", "arm B ranker models, used with the generative list")
	rolloutFlag := flag.String("rollout-flag", "", "Redis key with the generative channel's rollout percentage (Q29); empty: on for everyone")
	flagRefresh := flag.Duration("flag-refresh", time.Second, "re-read the rollout percentage after this")
	treatDelay := flag.Duration("treatment-delay", 0, "experiment only: extra latency on the treatment path (Q29 bad version)")
	maxConnAge := flag.Duration("max-conn-age", 0, "close client connections after this so load rebalances (Q30); 0: never. 30s measured harmful with the host client, see Q30")
	version := flag.String("version", "dev", "version reported in responses and gateway_build_info (Q30)")
	extraLatency := flag.Duration("extra-latency", 0, "experiment only: extra latency on every request (Q30 slow canary)")
	rankTop := flag.Int("rank-top", 20, "length of each ranked list")
	brRatio := flag.Float64("breaker-ratio", 0.5, "open the Redis breaker when this share of calls fails ...")
	brMinCalls := flag.Int("breaker-min-calls", 20, "... over at least this many calls ...")
	brWindow := flag.Duration("breaker-window", time.Second, "... in this window")
	brCooldown := flag.Duration("breaker-cooldown", time.Second, "how long the breaker stays open before one probe")
	flag.Parse()

	rdb := redis.NewClient(&redis.Options{
		Addr: *redisAddr, DB: *redisDB,
		ContextTimeoutEnabled: true, // go-redis ignores context deadlines on sockets unless this is set
		MaxRetries:            -1,   // no retries: a retry after a timeout would blow the request budget
		DialTimeout:           *redisTimeout,
		MinIdleConns:          *minIdle,
	})

	br := newBreaker(*brRatio, *brMinCalls, *brWindow, *brCooldown)
	br.onChange = func(from, to breakerState) {
		breakerStateGauge.Set(float64(to))
		breakerTransitions.WithLabelValues(to.String()).Inc()
		log.Printf("redis breaker %s -> %s", from, to)
	}
	var rb, rg *rankSet
	if *rankBase != "" {
		var err error
		if rb, err = loadRankSet(*rankBase); err != nil {
			log.Fatal(err)
		}
		if rg, err = loadRankSet(*rankGen); err != nil {
			log.Fatal(err)
		}
		log.Printf("rankers: base %s, gen %s", *rankBase, *rankGen)
	}
	s := &server{rankBase: rb, rankGen: rg, rankTop: *rankTop, rdb: rdb, br: br, trending: newTrendingCache(rdb, br, *trendingN, *trendingTTL, *redisTimeout),
		covis:    &covisStore{rdb: rdb, br: br, refresh: *covisRefresh, nOut: *covisN},
		genQuota: *genQuota, redisTimeout: *redisTimeout, defaultK: *k,
		flag: &flagStore{rdb: rdb, key: *rolloutFlag, refresh: *flagRefresh}, treatDelay: *treatDelay,
		version: *version, extraLatency: *extraLatency}
	buildInfo.WithLabelValues(*version).Set(1)

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	// Q30: long-lived gRPC connections stay on the pod they first reached, so a pod added later
	// (a canary, a scale-up) gets no traffic from existing clients. After -max-conn-age the
	// server asks the client to reconnect (GOAWAY; in-flight calls finish within the grace),
	// and the new connection lands wherever the Service sends it.
	var gopts []grpc.ServerOption
	if *maxConnAge > 0 {
		gopts = append(gopts, grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionAge: *maxConnAge, MaxConnectionAgeGrace: 10 * time.Second}))
	}
	g := grpc.NewServer(gopts...)
	pb.RegisterRecommenderServer(g, s)
	// Readiness (Q28): only this pod's own state. Models are loaded above (or we exited), so
	// once listening the pod can serve; Redis is deliberately not checked (shared by every pod).
	hs := health.NewServer()
	healthpb.RegisterHealthServer(g, hs)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	// Liveness: the process responds. No dependency checks: restarting does not fix Redis.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	go func() { log.Println(http.ListenAndServe(*metricsAddr, mux)) }()

	go func() {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
		<-ch
		hs.Shutdown() // NOT_SERVING: stop being picked for new connections while draining
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		go func() { <-ctx.Done(); g.Stop() }()
		g.GracefulStop() // finish in-flight requests, then exit
	}()

	log.Printf("gateway on %s, metrics on %s, redis %s db %d, timeout %s", *addr, *metricsAddr, *redisAddr, *redisDB, *redisTimeout)
	// Q30 warm-up before Ready: the trending window and the covis version a first request
	// needs. Errors are ignored: Redis is shared and must not decide readiness (Q28).
	wctx, wcancel := context.WithTimeout(context.Background(), time.Second)
	s.trending.get(wctx, lastClosedWindowEnd(time.Now().UnixMilli()))
	s.covis.currentVersion(wctx)
	wcancel()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	if err := g.Serve(lis); err != nil {
		log.Fatal(err)
	}
}
