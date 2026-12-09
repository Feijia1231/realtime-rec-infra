// Command rollout ramps the generative channel through percentage stages and rolls it back
// automatically when the treatment arm is worse than the control arm (design:
// docs/design-questions.md Q29).
//
// Every tick it scrapes /metrics of every ready gateway pod (found through a headless
// Service), turns the per-arm counters and latency histograms into per-tick deltas, and
// judges the last `window` of them. Rules (treatment vs control, same window):
//
//	error rate    > control + 0.5 points
//	degraded rate > control + 2 points
//	p99 latency   > 1.5 x control + 2 ms
//
// judged only with >= min-n requests in each arm. A stage is passed after `hold` with a
// passing judgement; a failed judgement sets the flag to 0 (rollback) and ends the run.
// Events go to stdout and to the Redis list rollout:events (JSON, unix ms).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/redis/go-redis/v9"
)

type armStats struct {
	n, errs, degraded float64
	buckets           map[float64]float64 // upper bound -> cumulative count
}

// snapshot: per arm, from one scrape of one pod.
type snapshot map[string]*armStats

func newArm() *armStats { return &armStats{buckets: map[float64]float64{}} }

func scrape(ctx context.Context, url string) (snapshot, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	// zero-value TextParser panics in prometheus/common >= 0.6x (no validation scheme)
	p := expfmt.NewTextParser(model.UTF8Validation)
	fams, err := p.TextToMetricFamilies(resp.Body)
	if err != nil {
		return nil, err
	}
	s := snapshot{}
	get := func(arm string) *armStats {
		if s[arm] == nil {
			s[arm] = newArm()
		}
		return s[arm]
	}
	if f := fams["gateway_arm_requests_total"]; f != nil {
		for _, m := range f.Metric {
			var arm, outcome string
			for _, l := range m.Label {
				switch l.GetName() {
				case "arm":
					arm = l.GetValue()
				case "outcome":
					outcome = l.GetValue()
				}
			}
			a, v := get(arm), m.GetCounter().GetValue()
			a.n += v
			switch outcome {
			case "error":
				a.errs += v
			case "degraded":
				a.degraded += v
			}
		}
	}
	if f := fams["gateway_arm_request_seconds"]; f != nil {
		for _, m := range f.Metric {
			arm := ""
			for _, l := range m.Label {
				if l.GetName() == "arm" {
					arm = l.GetValue()
				}
			}
			a := get(arm)
			for _, b := range m.GetHistogram().GetBucket() {
				a.buckets[b.GetUpperBound()] = float64(b.GetCumulativeCount())
			}
			a.buckets[math.Inf(1)] = float64(m.GetHistogram().GetSampleCount())
		}
	}
	return s, nil
}

// delta: cur - prev; a counter that went down means the pod restarted: count cur from zero.
func delta(cur, prev snapshot) snapshot {
	out := snapshot{}
	for arm, c := range cur {
		p := prev[arm]
		if p == nil || c.n < p.n {
			p = newArm()
		}
		d := newArm()
		d.n, d.errs, d.degraded = c.n-p.n, c.errs-p.errs, c.degraded-p.degraded
		for ub, v := range c.buckets {
			d.buckets[ub] = v - p.buckets[ub]
		}
		out[arm] = d
	}
	return out
}

func add(dst, src snapshot) {
	for arm, s := range src {
		d := dst[arm]
		if d == nil {
			d = newArm()
			dst[arm] = d
		}
		d.n += s.n
		d.errs += s.errs
		d.degraded += s.degraded
		for ub, v := range s.buckets {
			d.buckets[ub] += v
		}
	}
}

// quantile: linear interpolation inside the bucket, as Prometheus' histogram_quantile.
func quantile(q float64, a *armStats) float64 {
	if a == nil || len(a.buckets) == 0 {
		return math.NaN()
	}
	ubs := make([]float64, 0, len(a.buckets))
	for ub := range a.buckets {
		ubs = append(ubs, ub)
	}
	sort.Float64s(ubs)
	total := a.buckets[math.Inf(1)]
	if total == 0 {
		return math.NaN()
	}
	rank := q * total
	prevUB, prevC := 0.0, 0.0
	for _, ub := range ubs {
		c := a.buckets[ub]
		if c >= rank {
			if math.IsInf(ub, 1) {
				return prevUB // above the largest finite bucket: report its bound
			}
			if c == prevC {
				return ub
			}
			return prevUB + (ub-prevUB)*(rank-prevC)/(c-prevC)
		}
		prevUB, prevC = ub, c
	}
	return prevUB
}

type judgement struct {
	TreatN, ControlN         float64
	TreatErr, ControlErr     float64 // rates
	TreatDeg, ControlDeg     float64
	TreatP99ms, ControlP99ms float64
	Enough                   bool
	Fail                     string // "" when passing
}

func judge(w snapshot, minN float64) judgement {
	t, c := w["treatment"], w["control"]
	if t == nil {
		t = newArm()
	}
	if c == nil {
		c = newArm()
	}
	rate := func(x, n float64) float64 {
		if n == 0 {
			return 0
		}
		return x / n
	}
	j := judgement{TreatN: t.n, ControlN: c.n,
		TreatErr: rate(t.errs, t.n), ControlErr: rate(c.errs, c.n),
		TreatDeg: rate(t.degraded, t.n), ControlDeg: rate(c.degraded, c.n),
		TreatP99ms: quantile(.99, t) * 1000, ControlP99ms: quantile(.99, c) * 1000}
	for _, v := range []*float64{&j.TreatP99ms, &j.ControlP99ms} {
		if math.IsNaN(*v) {
			*v = -1 // no samples; NaN cannot be encoded as JSON
		}
	}
	j.Enough = t.n >= minN && c.n >= minN
	if !j.Enough {
		return j
	}
	switch {
	case j.TreatErr > j.ControlErr+0.005:
		j.Fail = "error_rate"
	case j.TreatDeg > j.ControlDeg+0.02:
		j.Fail = "degraded_rate"
	case j.TreatP99ms > 1.5*j.ControlP99ms+2:
		j.Fail = "p99_latency"
	}
	return j
}

func main() {
	pods := flag.String("pods", "gateway-pods", "headless Service name resolving to every ready gateway pod")
	metricsPort := flag.Int("metrics-port", 9102, "gateway metrics port")
	redisAddr := flag.String("redis-addr", "redis:6379", "Redis with the flag")
	flagKey := flag.String("flag", "flag:gen_pct", "rollout percentage key")
	// no 100 stage: at 100% there is no control arm to compare with; passing the last stage
	// switches to 100% and ends the run
	stagesS := flag.String("stages", "1,10,50", "percentages judged against the control arm")
	hold := flag.Duration("hold", 30*time.Second, "minimum time per stage")
	window := flag.Duration("window", 30*time.Second, "judgement window")
	tick := flag.Duration("tick", 5*time.Second, "scrape interval")
	minN := flag.Float64("min-n", 200, "treatment (and control) requests needed in the window to judge")
	mode := flag.String("mode", "flag", "flag: ramp the generative channel's flag (Q29); canary: judge gateway-canary pods (Q30)")
	canaryDeploy := flag.String("canary", "gateway-canary", "canary Deployment (mode canary)")
	stableDeploy := flag.String("stable", "gateway", "stable Deployment, receives the canary's spec on promotion")
	selector := flag.String("selector", "app=gateway", "pods of both tracks (label track=canary|stable)")
	readyTimeout := flag.Duration("ready-timeout", 60*time.Second, "canary must be Ready within this")
	grace := flag.Duration("grace", 15*time.Second, "canary warm-up after Ready, not judged")
	eventsKey := flag.String("events", "rollout:events", "Redis list for events")
	maxStage := flag.Duration("max-stage", 5*time.Minute, "give up (roll back) if a stage / the canary cannot be judged for this long")
	flag.Parse()

	var stages []int
	for _, s := range strings.Split(*stagesS, ",") {
		v, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			log.Fatal(err)
		}
		stages = append(stages, v)
	}
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr})
	emit := func(ev map[string]any) {
		ev["ts_ms"] = time.Now().UnixMilli()
		b, err := json.Marshal(ev)
		if err != nil {
			log.Println("event not encodable:", err)
			return
		}
		fmt.Println(string(b))
		if err := rdb.RPush(ctx, *eventsKey, b).Err(); err != nil {
			log.Println("events:", err)
		}
	}
	if *mode == "canary" {
		runCanary(canaryConfig{canary: *canaryDeploy, stable: *stableDeploy, selector: *selector,
			metricsPort: *metricsPort, readyTimeout: *readyTimeout, grace: *grace,
			hold: *hold, window: *window, tick: *tick, minN: *minN, maxWait: *maxStage}, emit)
		return
	}
	setPct := func(p int) {
		if err := rdb.Set(ctx, *flagKey, p, 0).Err(); err != nil {
			log.Fatal(err) // the controller cannot act without the flag: stop loudly
		}
	}

	prev := map[string]snapshot{}
	var ticks []snapshot // per-tick deltas of the current stage, newest last
	keep := int(*window / *tick)
	stage := 0
	setPct(stages[0])
	stageStart := time.Now()
	emit(map[string]any{"event": "stage", "pct": stages[0]})
	for range time.Tick(*tick) {
		ips, err := net.LookupHost(*pods)
		if err != nil {
			log.Println("lookup:", err)
			continue
		}
		d := snapshot{}
		seen := map[string]bool{}
		for _, ip := range ips {
			seen[ip] = true
			sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			cur, err := scrape(sctx, fmt.Sprintf("http://%s/metrics", net.JoinHostPort(ip, strconv.Itoa(*metricsPort))))
			cancel()
			if err != nil {
				log.Println("scrape", ip, err)
				continue
			}
			if p, ok := prev[ip]; ok {
				add(d, delta(cur, p))
			} // a pod seen for the first time only sets its baseline
			prev[ip] = cur
		}
		for ip := range prev {
			if !seen[ip] {
				delete(prev, ip)
			}
		}
		ticks = append(ticks, d)
		if len(ticks) > keep {
			ticks = ticks[1:]
		}
		w := snapshot{}
		for _, t := range ticks {
			add(w, t)
		}
		j := judge(w, *minN)
		emit(map[string]any{"event": "judge", "pct": stages[stage], "pods": len(ips), "j": j})
		switch {
		case j.Fail != "":
			setPct(0)
			emit(map[string]any{"event": "rollback", "from_pct": stages[stage], "reason": j.Fail, "j": j})
			return
		case j.Enough && time.Since(stageStart) >= *hold:
			if stage == len(stages)-1 {
				setPct(100)
				emit(map[string]any{"event": "complete", "pct": 100})
				return
			}
			stage++
			setPct(stages[stage])
			stageStart, ticks = time.Now(), nil // judge each stage on its own traffic
			emit(map[string]any{"event": "stage", "pct": stages[stage]})
		case time.Since(stageStart) > *maxStage:
			setPct(0)
			emit(map[string]any{"event": "rollback", "from_pct": stages[stage], "reason": "not_enough_traffic"})
			return
		}
	}
}
