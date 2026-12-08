package main

import (
	"encoding/binary"
	"testing"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

func pack(pairs ...[2]uint32) string {
	b := make([]byte, 8*len(pairs))
	for i, p := range pairs {
		binary.LittleEndian.PutUint32(b[8*i:], p[0])
		binary.LittleEndian.PutUint32(b[8*i+4:], p[1])
	}
	return string(b)
}

func TestUniqueNewestFirst(t *testing.T) {
	got := uniqueNewestFirst([]int64{1, 2, 1, 3, 2})
	want := []int64{2, 3, 1}
	for i := range want {
		if got[i] != want[i] || len(got) != len(want) {
			t.Fatalf("got %v want %v", got, want)
		}
	}
}

func TestUnpackNeighbours(t *testing.T) {
	nb := unpackNeighbours(pack([2]uint32{7, 10}, [2]uint32{9, 4}))
	if len(nb.aids) != 2 || nb.aids[1] != 9 || nb.scores[0] != 10 || nb.scores[1] != 4 {
		t.Fatalf("got %+v", nb)
	}
}

func TestCovisScoresNormaliseRecencyTies(t *testing.T) {
	recent := []int64{100, 200, 300} // newest first; 300 has no neighbours
	nbs := []*neighbours{
		{aids: []int64{5, 6}, scores: []float64{10, 5}}, // normalised: 1.0, 0.5 at weight 1.0
		{aids: []int64{6, 4}, scores: []float64{2, 2}},  // normalised: 1.0, 1.0 at weight recencyWeight(1)
		nil,
	}
	got, all := covisScores(recent, nbs, 10)
	w1 := recencyWeight(1)
	want := []covisCand{{6, 0.5 + w1, 2}, {5, 1.0, 1}, {4, w1, 1}}
	if len(got) != len(want) {
		t.Fatalf("got %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("position %d: got %+v want %+v", i, got[i], want[i])
		}
	}
	if len(all) != 3 || all[4].hits != 1 {
		t.Fatalf("all scored aids: %v", all)
	}
	// equal scores: smaller aid first
	tie, _ := covisScores([]int64{1}, []*neighbours{{aids: []int64{9, 3}, scores: []float64{4, 4}}}, 10)
	if tie[0].aid != 3 || tie[1].aid != 9 {
		t.Fatalf("ties must go to the smaller aid: %v", tie)
	}
	if top, all2 := covisScores(recent, nbs, 2); len(top) != 2 || len(all2) != 3 {
		n := len(top)
		t.Fatalf("nOut not respected: %d", n)
	}
}

func TestRecencyWeightEnds(t *testing.T) {
	// 0.09999999999999998 is what Python prints for 1.0 - 0.9 * 19 / 19. Not the Go constant
	// 1.0-0.9: Go folds constants exactly (= 0.1), which is NOT what float64 arithmetic gives.
	if recencyWeight(0) != 1.0 || recencyWeight(19) != 0.09999999999999998 {
		t.Fatalf("%v %v", recencyWeight(0), recencyWeight(19))
	}
}

func TestMergeOrderRecentCovisTrending(t *testing.T) {
	cv := []covisCand{{aid: 205, score: 3, hits: 2}, {aid: 50, score: 2, hits: 1}}
	trend := []*pb.Candidate{{Aid: 50, Source: pb.Source_SOURCE_TRENDING, Score: 8}, {Aid: 7, Source: pb.Source_SOURCE_TRENDING}}
	got := merge(channels{recent: []int64{101, 205}, covis: cv, trending: trend}, 10)
	annotate(got, map[int64]*covisCand{205: &cv[0], 50: &cv[1]}, nil)
	want := []int64{205, 101, 50, 7}
	if len(got) != len(want) {
		t.Fatalf("got %d candidates", len(got))
	}
	for i, c := range got {
		if c.Aid != want[i] {
			t.Fatalf("position %d: got %d want %d", i, c.Aid, want[i])
		}
	}
	// 205: recent and covis; 50: covis and trending, with both scores
	if s := got[0].Sources; len(s) != 2 || s[1] != pb.Source_SOURCE_COVIS || got[0].CovisHits != 2 {
		t.Fatalf("205: %v", got[0])
	}
	if c := got[2]; c.Source != pb.Source_SOURCE_COVIS || len(c.Sources) != 2 || c.Score != 8 || c.CovisScore != 2 {
		t.Fatalf("50: %v", c)
	}
	if trend[0].Sources != nil {
		t.Fatal("cached trending candidates must not be modified")
	}
}

func TestMergeGenQuotaAndRank(t *testing.T) {
	cv := []covisCand{{aid: 50}, {aid: 60}}
	trend := []*pb.Candidate{{Aid: 7, Source: pb.Source_SOURCE_TRENDING, Score: 1}}
	beam := []int64{60, 70, 80, 90} // whole beam; quota 2 -> 60, 70 retrieved
	got := merge(channels{recent: []int64{101}, covis: cv, gen: beam[:2], trending: trend}, 10)
	annotate(got, nil, beam)
	want := []int64{101, 50, 60, 70, 7}
	for i, c := range got {
		if c.Aid != want[i] || len(got) != len(want) {
			t.Fatalf("got %v", got)
		}
	}
	// 60: covis and gen; rank 0 in the beam. 101 and 7: not in the beam -> no rank (null).
	if s := got[2].Sources; len(s) != 2 || s[1] != pb.Source_SOURCE_GEN || got[2].GenRank == nil || *got[2].GenRank != 0 {
		t.Fatalf("60: %v", got[2])
	}
	if got[0].GenRank != nil || got[4].GenRank != nil || *got[3].GenRank != 1 {
		t.Fatalf("ranks: %v", got)
	}
}

func TestGenStatus(t *testing.T) {
	g := &genList{version: 10, aids: []int64{1}}
	cases := []struct {
		ok, found bool
		sv        int64
		g         *genList
		want      string
	}{
		{true, true, 10, g, "used"},   // list reflects the session's newest known event
		{true, true, 9, g, "used"},    // list newer than Spark's features (the usual case)
		{true, true, 11, g, "stale"},  // list missed an event Spark already has
		{true, false, -1, g, "used"},  // new session: list exists before Spark wrote features
		{true, true, 5, nil, "missing"},
		{true, true, 5, &genList{version: 10}, "missing"},
		{false, false, -1, g, "no_session"},
	}
	for _, c := range cases {
		if got := genStatus(c.ok, c.found, c.sv, c.g); got != c.want {
			t.Fatalf("%+v: got %s", c, got)
		}
	}
}
