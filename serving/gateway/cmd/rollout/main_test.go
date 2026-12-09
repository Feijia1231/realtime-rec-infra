package main

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
)

func arm(n, errs, deg float64, b map[float64]float64) *armStats {
	b[math.Inf(1)] = n
	return &armStats{n: n, errs: errs, degraded: deg, buckets: b}
}

func TestQuantileInterpolates(t *testing.T) {
	// 100 requests: 90 <= 2 ms, 10 in (2, 4] ms -> p99 at 0.9 of the way into (2, 4]
	a := arm(100, 0, 0, map[float64]float64{.002: 90, .004: 100})
	if got := quantile(.99, a); math.Abs(got-0.0038) > 1e-12 {
		t.Fatalf("p99 = %v, want 0.0038", got)
	}
}

func TestJudge(t *testing.T) {
	ctl := arm(1000, 0, 10, map[float64]float64{.003: 990, .004: 1000})
	ok := arm(300, 0, 3, map[float64]float64{.003: 297, .004: 300})
	slow := arm(300, 0, 3, map[float64]float64{.003: 100, .025: 300})
	if j := judge(snapshot{"control": ctl, "treatment": ok}, 200); !j.Enough || j.Fail != "" {
		t.Fatalf("healthy treatment judged %+v", j)
	}
	if j := judge(snapshot{"control": ctl, "treatment": slow}, 200); j.Fail != "p99_latency" {
		t.Fatalf("slow treatment judged %+v", j)
	}
	if j := judge(snapshot{"control": ctl, "treatment": arm(300, 0, 30, map[float64]float64{.003: 300})}, 200); j.Fail != "degraded_rate" {
		t.Fatalf("degraded treatment judged %+v", j)
	}
	if j := judge(snapshot{"control": ctl, "treatment": arm(100, 50, 0, map[float64]float64{.003: 100})}, 200); j.Enough || j.Fail != "" {
		t.Fatalf("too few requests must not be judged: %+v", j)
	}
}

func TestDeltaAfterRestart(t *testing.T) {
	prev := snapshot{"control": arm(500, 0, 0, map[float64]float64{.003: 500})}
	cur := snapshot{"control": arm(20, 0, 0, map[float64]float64{.003: 20})} // pod restarted
	if d := delta(cur, prev); d["control"].n != 20 {
		t.Fatalf("after a restart the delta is the new count, got %v", d["control"].n)
	}
}

// The scrape path end to end on real gateway output (the first cluster run panicked here).
func TestScrapeParsesGatewayMetrics(t *testing.T) {
	body := `# HELP gateway_arm_requests_total x
# TYPE gateway_arm_requests_total counter
gateway_arm_requests_total{arm="control",outcome="ok"} 90
gateway_arm_requests_total{arm="control",outcome="degraded"} 10
gateway_arm_requests_total{arm="treatment",outcome="error"} 1
# HELP gateway_arm_request_seconds x
# TYPE gateway_arm_request_seconds histogram
gateway_arm_request_seconds_bucket{arm="control",le="0.002"} 60
gateway_arm_request_seconds_bucket{arm="control",le="0.004"} 100
gateway_arm_request_seconds_bucket{arm="control",le="+Inf"} 100
gateway_arm_request_seconds_sum{arm="control"} 0.2
gateway_arm_request_seconds_count{arm="control"} 100
`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte(body)) }))
	defer srv.Close()
	s, err := scrape(context.Background(), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	c := s["control"]
	if c.n != 100 || c.degraded != 10 || s["treatment"].errs != 1 || c.buckets[.004] != 100 {
		t.Fatalf("parsed %+v / %+v", c, s["treatment"])
	}
}

func TestJudgeWithoutSamplesIsEncodable(t *testing.T) {
	j := judge(snapshot{}, 200)
	if _, err := json.Marshal(j); err != nil || j.Enough {
		t.Fatalf("empty window: %+v, %v", j, err)
	}
}
