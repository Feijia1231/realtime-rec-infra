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
