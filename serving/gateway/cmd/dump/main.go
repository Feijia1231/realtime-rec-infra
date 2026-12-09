// Command dump sends one Recommend request per input line ("session_id request_ts_ms")
// and writes each response as one JSON line: what the gateway saw (features, trending window,
// degraded reasons). Used by tools/consistency_check.py to compare online vs offline features.
//
//	go run ./cmd/dump -in requests.txt -out responses.jsonl -addr 127.0.0.1:50052
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:50051", "gateway address (not localhost: ::1 is tried first, ~2 s, Q28)")
	in := flag.String("in", "", "input file: session_id request_ts_ms per line")
	out := flag.String("out", "", "output JSON lines")
	k := flag.Int("k", 200, "candidates to request")
	debug := flag.Bool("debug", false, "ask for each candidate's ranker features (Q25)")
	flag.Parse()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewRecommenderClient(conn)

	f, err := os.Open(*in)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	w, err := os.Create(*out)
	if err != nil {
		log.Fatal(err)
	}
	defer w.Close()
	bw := bufio.NewWriter(w)
	defer bw.Flush()

	marshal := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}
	sc := bufio.NewScanner(f)
	n := 0
	for sc.Scan() {
		parts := strings.Fields(sc.Text())
		if len(parts) != 2 {
			continue
		}
		sid, _ := strconv.ParseInt(parts[0], 10, 64)
		ts, _ := strconv.ParseInt(parts[1], 10, 64)
		resp, err := client.Recommend(context.Background(), &pb.RecommendRequest{SessionId: sid, RequestTs: ts, K: int32(*k), DebugFeatures: *debug})
		if err != nil {
			log.Fatalf("session %d: %v", sid, err)
		}
		b, err := marshal.Marshal(resp)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Fprintf(bw, "{\"session_id\":%d,\"response\":%s}\n", sid, b)
		n++
	}
	log.Printf("%d responses -> %s", n, *out)
}
