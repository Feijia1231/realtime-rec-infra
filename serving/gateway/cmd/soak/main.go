// Command soak sends requests at a fixed rate for a fixed time and, unlike cmd/client, keeps
// going on errors: it counts them per second, so a rolling update or a rollout can be watched
// from the client's side (design: docs/design-questions.md Q28).
//
//	go run ./cmd/soak -addr 127.0.0.1:50061 -sessions s.txt -ts 2022-08-01T09:56:25Z -rate 200 -duration 60s
//
// Output: one line per second (t, ok, degraded, treatment-arm responses, errors by gRPC code),
// then a JSON summary with the start time (unix ms) to line seconds up with other logs.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

type second struct {
	ok, degraded int
	treatment    int            // successful responses served by the rollout's treatment arm (Q29)
	versions     map[string]int // successful responses by serving version (Q30)
	errs         map[string]int
	lat          []time.Duration
}

func main() {
	addr := flag.String("addr", "127.0.0.1:50061", "gateway address")
	sessionsFile := flag.String("sessions", "", "file with one session_id per line")
	ts := flag.String("ts", "", "request time, RFC3339 (UTC); empty = live")
	k := flag.Int("k", 200, "candidates")
	rate := flag.Int("rate", 200, "requests per second")
	duration := flag.Duration("duration", 60*time.Second, "how long to send")
	conns := flag.Int("conns", 4, "gRPC connections (each pinned to one pod by the Service)")
	timeout := flag.Duration("timeout", time.Second, "per-request deadline")
	// Q30: round_robin sends each request to the next ready address of a dns:/// target (a
	// headless Service: one address per pod), instead of pinning a connection to one pod.
	lb := flag.String("lb", "", "gRPC load-balancing policy, e.g. round_robin with -addr dns:///gateway-pods:50051")
	flag.Parse()

	ids := readIDs(*sessionsFile)
	var reqTs int64
	if *ts != "" {
		t, err := time.Parse(time.RFC3339, *ts)
		if err != nil {
			log.Fatal(err)
		}
		reqTs = t.UnixMilli()
	}
	clients := make([]pb.RecommenderClient, *conns)
	for i := range clients {
		opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		if *lb != "" {
			opts = append(opts, grpc.WithDefaultServiceConfig(fmt.Sprintf(`{"loadBalancingConfig":[{%q:{}}]}`, *lb)))
		}
		cc, err := grpc.NewClient(*addr, opts...)
		if err != nil {
			log.Fatal(err)
		}
		defer cc.Close()
		clients[i] = pb.NewRecommenderClient(cc)
	}

	n := int(duration.Seconds())
	secs := make([]second, n)
	for i := range secs {
		secs[i].errs = map[string]int{}
		secs[i].versions = map[string]int{}
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := time.Now()
	interval := time.Second / time.Duration(*rate)
	for i := 0; ; i++ {
		at := start.Add(time.Duration(i) * interval) // open loop: a slow server does not slow the sender
		if at.Sub(start) >= *duration {
			break
		}
		time.Sleep(time.Until(at))
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), *timeout)
			defer cancel()
			t0 := time.Now()
			resp, err := clients[i%len(clients)].Recommend(ctx, &pb.RecommendRequest{
				SessionId: ids[rand.Intn(len(ids))], RequestTs: reqTs, K: int32(*k)})
			lat := time.Since(t0)
			s := int(t0.Sub(start).Seconds())
			if s >= n {
				s = n - 1
			}
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil:
				secs[s].errs[status.Code(err).String()]++
			case resp.Degraded:
				secs[s].degraded++
			default:
				secs[s].ok++
			}
			if err == nil {
				secs[s].lat = append(secs[s].lat, lat)
				if resp.Arm == "treatment" {
					secs[s].treatment++
				}
				secs[s].versions[resp.Version]++
			}
		}(i)
	}
	wg.Wait()

	total := map[string]int{}
	var all []time.Duration
	for t, s := range secs {
		e, _ := json.Marshal(s.errs)
		v, _ := json.Marshal(s.versions)
		fmt.Printf("t=%d ok=%d degraded=%d treatment=%d errors=%s versions=%s\n", t, s.ok, s.degraded, s.treatment, e, v)
		for name, c := range s.versions {
			total["version_"+name] += c
		}
		total["treatment"] += s.treatment
		total["ok"] += s.ok
		total["degraded"] += s.degraded
		for c, v := range s.errs {
			total["error_"+c] += v
		}
		all = append(all, s.lat...)
	}
	sort.Slice(all, func(a, b int) bool { return all[a] < all[b] })
	q := func(p float64) string {
		if len(all) == 0 {
			return ""
		}
		return all[int(p*float64(len(all)-1))].String()
	}
	out, _ := json.Marshal(map[string]any{"start_ms": start.UnixMilli(), "rate": *rate, "seconds": n, "conns": *conns, "counts": total,
		"p50": q(0.5), "p99": q(0.99), "max": q(1)})
	fmt.Println(string(out))
}

func readIDs(path string) []int64 {
	f, err := os.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	var ids []int64
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if v, err := strconv.ParseInt(sc.Text(), 10, 64); err == nil {
			ids = append(ids, v)
		}
	}
	if len(ids) == 0 {
		log.Fatalf("no session ids in %s", path)
	}
	return ids
}
