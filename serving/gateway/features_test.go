package main

import (
	"strconv"
	"testing"
	"time"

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
	got := merge([]int64{101, 205, 333}, trend, 10)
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
	if n := len(merge([]int64{1, 2, 3}, trend, 2)); n != 2 {
		t.Fatalf("k not respected: %d", n)
	}
}
