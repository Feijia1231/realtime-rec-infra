// Command client sends Recommend requests: one request printed as JSON, or -n requests
// with the latency distribution as seen by the client.
//
//	go run ./cmd/client -session 42 -ts 2022-08-28T20:30:00Z
//	go run ./cmd/client -session 42 -ts 2022-08-28T20:30:00Z -n 10000
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sort"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

func main() {
	addr := flag.String("addr", "localhost:50051", "gateway address")
	session := flag.Int64("session", 0, "session_id")
	ts := flag.String("ts", "", "request time, RFC3339 (UTC); empty = live (gateway wall clock)")
	k := flag.Int("k", 20, "candidates")
	n := flag.Int("n", 1, "number of requests; > 1 prints latency percentiles instead of the response")
	flag.Parse()

	var reqTs int64
	if *ts != "" {
		t, err := time.Parse(time.RFC3339, *ts)
		if err != nil {
			log.Fatal(err)
		}
		reqTs = t.UnixMilli()
	}

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	c := pb.NewRecommenderClient(conn)
	req := &pb.RecommendRequest{SessionId: *session, RequestTs: reqTs, K: int32(*k)}

	if *n == 1 {
		resp, err := c.Recommend(context.Background(), req)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(protojson.MarshalOptions{Multiline: true}.Format(resp))
		return
	}

	lat := make([]time.Duration, 0, *n)
	deg := 0
	for i := 0; i < *n; i++ {
		t0 := time.Now()
		resp, err := c.Recommend(context.Background(), req)
		if err != nil {
			log.Fatal(err)
		}
		lat = append(lat, time.Since(t0))
		if resp.Degraded {
			deg++
		}
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p := func(q float64) time.Duration { return lat[int(q*float64(len(lat)-1))] }
	fmt.Printf("n=%d degraded=%d p50=%s p95=%s p99=%s max=%s\n", *n, deg, p(0.5), p(0.95), p(0.99), lat[len(lat)-1])
}
