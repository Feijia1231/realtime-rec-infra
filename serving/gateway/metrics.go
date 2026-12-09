package main

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
)

var (
	stageSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "gateway_stage_seconds", Help: "Recommend latency by stage (session / covis / trending / items / rank).",
		Buckets: prometheus.ExponentialBuckets(0.00005, 2, 16), // 50 us .. ~1.6 s
	}, []string{"stage"})
	rankRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_rank_requests_total", Help: "Requests by ranker used (gen / base / none), Q25.",
	}, []string{"ranker"})
	genRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_gen_requests_total", Help: "Requests by generative list status (used / missing / stale / no_session / error), Q21.",
	}, []string{"status"})
	requests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_requests_total", Help: "Recommend requests by outcome (ok / degraded).",
	}, []string{"outcome"})
	degraded = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_degraded_total", Help: "Degraded requests by reason (one request can have several).",
	}, []string{"reason"})
	sessions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_sessions_total", Help: "Session lookups by state: active / idle / missing / future / error.",
	}, []string{"state"})
	latency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "gateway_request_seconds", Help: "Server-side Recommend latency.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16), // 0.1 ms .. ~3.3 s
	})
	// Q29: per-arm outcome and latency for the rollout controller. Finer buckets than
	// gateway_request_seconds: the guardrail compares p99s with a 1.5x margin.
	armRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_arm_requests_total", Help: "Requests by rollout arm (treatment / control) and outcome (ok / degraded / error).",
	}, []string{"arm", "outcome"})
	armLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "gateway_arm_request_seconds", Help: "Server-side Recommend latency by rollout arm.",
		Buckets: []float64{.0005, .001, .0015, .002, .0025, .003, .004, .005, .006, .008, .01, .0125, .015,
			.02, .025, .03, .04, .05, .075, .1, .25, 1},
	}, []string{"arm"})
	buildInfo = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_build_info", Help: "1, labelled with the serving version (Q30).",
	}, []string{"version"})
	parseErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_parse_errors_total", Help: "Malformed or missing session fields read from Redis.",
	}, []string{"field"})
	breakerStateGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "gateway_redis_breaker_state", Help: "Redis circuit breaker: 0 closed, 1 open, 2 half-open.",
	})
	breakerTransitions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_redis_breaker_transitions_total", Help: "Circuit breaker state changes by new state.",
	}, []string{"to"})
	redisLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "gateway_redis_seconds", Help: "Redis call latency by operation and result.",
		Buckets: prometheus.ExponentialBuckets(0.00005, 2, 16), // 50 us .. ~1.6 s
	}, []string{"op", "result"})
)

func observeRedis(op string, t0 time.Time, err error) {
	result := "ok"
	if err != nil {
		result = redisErrKind(err)
	}
	redisLatency.WithLabelValues(op, result).Observe(time.Since(t0).Seconds())
}

// redisErrKind separates "too slow" from "broken": they call for different fixes.
func redisErrKind(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, redis.Nil):
		return "nil"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case isNetTimeout(err): // go-redis surfaces a socket deadline as a net.Error, not DeadlineExceeded
		return "timeout"
	default:
		return "error"
	}
}

func isNetTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// isFailure: errors that say Redis is unhealthy. A missing key (redis.Nil) is a normal answer.
func isFailure(err error) bool {
	k := redisErrKind(err)
	return k == "timeout" || k == "error"
}

func stage(name string, t0 time.Time) {
	stageSeconds.WithLabelValues(name).Observe(time.Since(t0).Seconds())
}
