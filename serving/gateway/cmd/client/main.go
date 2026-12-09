// Command client sends Recommend requests: one request printed as JSON, or -n requests
// from -c concurrent workers with the latency distribution as seen by the client.
//
//	go run ./cmd/client -session 42 -ts 2022-08-28T20:30:00Z
//	go run ./cmd/client -session 42 -ts 2022-08-28T20:30:00Z -n 10000
//	go run ./cmd/client -sessions ids.txt -ts 2022-08-28T22:00:00Z -n 50000 -c 16
package main

import (
	"bufio"
	"context"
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
	"google.golang.org/protobuf/encoding/protojson"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:50051", "gateway address (not localhost: ::1 is tried first, ~2 s, Q28)")
	session := flag.Int64("session", 0, "session_id")
	sessionsFile := flag.String("sessions", "", "file with one session_id per line; each request picks one at random")
	ts := flag.String("ts", "", "request time, RFC3339 (UTC); empty = live (gateway wall clock)")
	k := flag.Int("k", 20, "candidates")
	n := flag.Int("n", 1, "number of requests; > 1 prints latency percentiles instead of the response")
	c := flag.Int("c", 1, "concurrent workers (requests in flight)")
	flag.Parse()

	var reqTs int64
	if *ts != "" {
		t, err := time.Parse(time.RFC3339, *ts)
		if err != nil {
			log.Fatal(err)
		}
		reqTs = t.UnixMilli()
	}
	ids := []int64{*session}
	if *sessionsFile != "" {
		ids = readIDs(*sessionsFile)
	}

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewRecommenderClient(conn)

	if *n == 1 {
		resp, err := client.Recommend(context.Background(), &pb.RecommendRequest{SessionId: ids[0], RequestTs: reqTs, K: int32(*k)})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(protojson.MarshalOptions{Multiline: true}.Format(resp))
		return
	}

	// Each worker sends requests back to back (closed loop): c requests are always in flight.
	var (
		mu  sync.Mutex
		lat = make([]time.Duration, 0, *n)
		deg int
		wg  sync.WaitGroup
	)
	jobs := make(chan struct{}, *n)
	for i := 0; i < *n; i++ {
		jobs <- struct{}{}
	}
	close(jobs)
	start := time.Now()
	for w := 0; w < *c; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			local := make([]time.Duration, 0, *n / *c + 1)
			d := 0
			for range jobs {
				req := &pb.RecommendRequest{SessionId: ids[rng.Intn(len(ids))], RequestTs: reqTs, K: int32(*k)}
				t0 := time.Now()
				resp, err := client.Recommend(context.Background(), req)
				if err != nil {
					log.Fatal(err)
				}
				local = append(local, time.Since(t0))
				if resp.Degraded {
					d++
				}
			}
			mu.Lock()
			lat = append(lat, local...)
			deg += d
			mu.Unlock()
		}(int64(w))
	}
	wg.Wait()
	wall := time.Since(start)

	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p := func(q float64) time.Duration { return lat[int(q*float64(len(lat)-1))] }
	fmt.Printf("n=%d c=%d throughput=%.0f req/s degraded=%d p50=%s p95=%s p99=%s max=%s\n",
		len(lat), *c, float64(len(lat))/wall.Seconds(), deg, p(0.5), p(0.95), p(0.99), lat[len(lat)-1])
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
