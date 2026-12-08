package main

import (
	"encoding/binary"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

func ms(s string) int64 {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t.UnixMilli()
}

func hash(lastTs int64) map[string]string {
	return map[string]string{
		"version": "9", "last_ts": strconv.FormatInt(lastTs, 10), "clicks_30m": "5", "carts_30m": "1", "orders_30m": "0",
		"distinct_aids_30m": "3", "mean_gap_s_30m": "12.5", "last_aids": "101,205,333",
	}
}

func TestMissingKeyIsNewSession(t *testing.T) {
	s := sessionFromHash(map[string]string{}, ms("2022-08-28T10:00:00Z"))
	if s.Found || len(s.LastAids) != 0 || s.Clicks_30M != 0 {
		t.Fatalf("got %+v", s)
	}
}

func TestActiveSessionKeepsCounts(t *testing.T) {
	s := sessionFromHash(hash(ms("2022-08-28T10:00:00Z")), ms("2022-08-28T10:29:59Z"))
	if s.Idle || s.Clicks_30M != 5 || s.DistinctAids_30M != 3 {
		t.Fatalf("got %+v", s)
	}
}

func TestIdleSessionZeroesWindowButKeepsRecentAids(t *testing.T) {
	// The example from Q11: last event 10:00, request 11:00.
	s := sessionFromHash(hash(ms("2022-08-28T10:00:00Z")), ms("2022-08-28T11:00:00Z"))
	if !s.Idle || s.Clicks_30M != 0 || s.Carts_30M != 0 || s.MeanGapS_30M != -1 {
		t.Fatalf("window counts not zeroed: %+v", s)
	}
	if len(s.LastAids) != 3 {
		t.Fatalf("recent aids dropped: %v", s.LastAids)
	}
}

func TestWindowBoundaryMatchesSpark(t *testing.T) {
	// Spark keeps events in (last_ts - 30 min, last_ts]; exactly 30 min old is out.
	s := sessionFromHash(hash(ms("2022-08-28T10:00:00Z")), ms("2022-08-28T10:30:00Z"))
	if !s.Idle || s.Clicks_30M != 0 {
		t.Fatalf("event exactly 30 min old must be out of the window: %+v", s)
	}
}

func TestFutureFeaturesDetected(t *testing.T) {
	s := sessionFromHash(hash(ms("2022-08-28T10:00:00Z")), ms("2022-08-28T09:00:00Z"))
	if !fromFuture(s, ms("2022-08-28T09:00:00Z")) {
		t.Fatal("features newer than the request must be flagged")
	}
}

func TestBerlinCalendar(t *testing.T) {
	// Q11: Friday 23:30 UTC is Saturday 01:30 in Germany (summer time, UTC+2).
	c := contextFeatures(ms("2022-08-26T23:30:00Z"))
	if c.Hour != 1 || c.Weekday != int32(time.Saturday) || !c.IsWeekend {
		t.Fatalf("got %+v", c)
	}
	// Winter: UTC+1.
	c = contextFeatures(ms("2022-12-02T23:30:00Z"))
	if c.Hour != 0 || c.Weekday != int32(time.Saturday) {
		t.Fatalf("got %+v", c)
	}
}

func TestLastClosedWindow(t *testing.T) {
	if got, want := lastClosedWindowEnd(ms("2022-08-28T10:20:00Z")), ms("2022-08-28T10:00:00Z"); got != want {
		t.Fatalf("got %d want %d", got, want)
	}
}

func TestMergeRecentFirstNoDuplicates(t *testing.T) {
	trend := []*pb.Candidate{{Aid: 333, Source: pb.Source_SOURCE_TRENDING}, {Aid: 7, Source: pb.Source_SOURCE_TRENDING}}
	got := merge(channels{recent: []int64{101, 205, 333}, trending: trend}, 10)
	want := []int64{333, 205, 101, 7}
	if len(got) != len(want) {
		t.Fatalf("got %d candidates", len(got))
	}
	for i, c := range got {
		if c.Aid != want[i] {
			t.Fatalf("position %d: got %d want %d", i, c.Aid, want[i])
		}
	}
	if got[0].Source != pb.Source_SOURCE_RECENT {
		t.Fatal("333 is a recent aid, must be tagged recent")
	}
	if n := len(merge(channels{recent: []int64{1, 2, 3}, trending: trend}, 2)); n != 2 {
		t.Fatalf("k not respected: %d", n)
	}
}

func TestMergeTagsEveryChannel(t *testing.T) {
	trend := []*pb.Candidate{{Aid: 7, Source: pb.Source_SOURCE_TRENDING, Score: 9}, {Aid: 101, Source: pb.Source_SOURCE_TRENDING, Score: 5}}
	got := merge(channels{recent: []int64{101, 205}, trending: trend}, 2) // k=2: full with recent aids, trending 101 still tags
	if len(got) != 2 || got[1].Aid != 101 {
		t.Fatalf("got %v", got)
	}
	if s := got[1].Sources; len(s) != 2 || s[1] != pb.Source_SOURCE_TRENDING || got[1].Score != 5 {
		t.Fatalf("101 was retrieved by both channels: %v", s)
	}
	if trend[1].Sources != nil {
		t.Fatal("cached trending candidates must not be modified")
	}
}

func TestMalformedFieldIsCountedNotFatal(t *testing.T) {
	h := hash(ms("2022-08-28T10:00:00Z"))
	h["clicks_30m"] = "abc"
	before := testutil.ToFloat64(parseErrors.WithLabelValues("clicks_30m"))
	s := sessionFromHash(h, ms("2022-08-28T10:05:00Z"))
	if s.Clicks_30M != 0 || s.Carts_30M != 1 {
		t.Fatalf("got %+v", s)
	}
	if testutil.ToFloat64(parseErrors.WithLabelValues("clicks_30m")) != before+1 {
		t.Fatal("parse error not counted")
	}
}

func TestLastAidsFromEvents(t *testing.T) {
	ev := ""
	for i := 0; i < 25; i++ { // 25 events: the last 20 aids, oldest first
		b := make([]byte, evSize)
		binary.LittleEndian.PutUint32(b, uint32(1000+i))
		b[4] = byte(i % 3)
		binary.LittleEndian.PutUint64(b[5:], uint64(1659300000000+int64(i)))
		ev += string(b)
	}
	got := lastAids(map[string]string{"ev": ev, "last_aids": "1,2"})
	if len(got) != 20 || got[0] != 1005 || got[19] != 1024 {
		t.Fatalf("got %v", got)
	}
	e := parseEvents(ev)
	if len(e) != 25 || e[24].typ != 0 || e[23].typ != 2 || e[24].ts != 1659300000024 {
		t.Fatalf("events %v", e[23:])
	}
	if old := lastAids(map[string]string{"last_aids": "1,2"}); len(old) != 2 {
		t.Fatal("keys written before Q23 still read last_aids")
	}
}
