package main

// Request-time feature rules (design: docs/design-questions.md Q11).
// Pure functions: no Redis, no clock, so they are unit-tested directly.

import (
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // embed the zone database: never depend on the machine's zoneinfo or local zone

	pb "github.com/Feijia1231/realtime-rec-infra/serving/gateway/recpb"
)

const windowMs = 30 * 60 * 1000 // must match WINDOW_MS in streaming/features/session_features.py

var berlin = mustZone("Europe/Berlin")

func mustZone(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

// sessionFromHash turns HGETALL sess:{id} into features as of nowMs.
// An empty hash means the key does not exist (Redis returns no fields, not an error).
func sessionFromHash(h map[string]string, nowMs int64) *pb.SessionFeatures {
	if len(h) == 0 {
		return &pb.SessionFeatures{Found: false, MeanGapS_30M: -1}
	}
	s := &pb.SessionFeatures{
		Found:            true,
		LastTs:           atoi64(h["last_ts"]),
		Clicks_30M:       int32(atoi64(h["clicks_30m"])),
		Carts_30M:        int32(atoi64(h["carts_30m"])),
		Orders_30M:       int32(atoi64(h["orders_30m"])),
		DistinctAids_30M: int32(atoi64(h["distinct_aids_30m"])),
		MeanGapS_30M:     atof(h["mean_gap_s_30m"], -1),
		LastAids:         parseAids(h["last_aids"]),
	}
	// Redis holds the window "as of the last event". With no event for 30 min every
	// counted event has left the window, so the true counts are 0 (Q11).
	// >= matches Spark's window (t - 30 min, t]: an event exactly 30 min old is already out.
	if nowMs-s.LastTs >= windowMs {
		s.Idle = true
		s.Clicks_30M, s.Carts_30M, s.Orders_30M, s.DistinctAids_30M = 0, 0, 0, 0
		s.MeanGapS_30M = -1
	}
	return s
}

// fromFuture reports features that include events after "now": an evaluation replay
// asking about a time Redis has already moved past. Using them would leak the future.
func fromFuture(s *pb.SessionFeatures, nowMs int64) bool {
	return s.Found && s.LastTs > nowMs
}

func contextFeatures(nowMs int64) *pb.ContextFeatures {
	t := time.UnixMilli(nowMs).In(berlin)
	wd := t.Weekday()
	return &pb.ContextFeatures{
		Hour:      int32(t.Hour()),
		Weekday:   int32(wd),
		IsWeekend: wd == time.Saturday || wd == time.Sunday,
	}
}

// lastClosedWindowEnd: end of the most recent 1-h window that is over at nowMs.
// Spark's windows are aligned to the epoch (UTC hours), so win_end is a multiple of 1 h.
// A request at 10:20 reads the window [09:00, 10:00), whose win_end is 10:00.
func lastClosedWindowEnd(nowMs int64) int64 {
	const hourMs = 3600 * 1000
	return nowMs / hourMs * hourMs
}

// merge: recent aids first (most recent first), then trending, no duplicates, at most k.
func merge(recent []int64, trending []*pb.Candidate, k int) []*pb.Candidate {
	out := make([]*pb.Candidate, 0, k)
	seen := make(map[int64]bool, k)
	for i := len(recent) - 1; i >= 0 && len(out) < k; i-- { // last_aids is oldest first
		if !seen[recent[i]] {
			seen[recent[i]] = true
			out = append(out, &pb.Candidate{Aid: recent[i], Source: pb.Source_SOURCE_RECENT})
		}
	}
	for _, c := range trending {
		if len(out) >= k {
			break
		}
		if !seen[c.Aid] {
			seen[c.Aid] = true
			out = append(out, c)
		}
	}
	return out
}

func parseAids(s string) []int64 {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]int64, 0, len(parts))
	for _, p := range parts {
		if v, err := strconv.ParseInt(p, 10, 64); err == nil {
			out = append(out, v)
		}
	}
	return out
}

func atoi64(s string) int64 {
	v, _ := strconv.ParseInt(s, 10, 64)
	return v
}

func atof(s string, def float64) float64 {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return def
	}
	return v
}
