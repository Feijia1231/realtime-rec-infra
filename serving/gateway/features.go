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
		LastTs:           num(h, "last_ts"),
		Clicks_30M:       int32(num(h, "clicks_30m")),
		Carts_30M:        int32(num(h, "carts_30m")),
		Orders_30M:       int32(num(h, "orders_30m")),
		DistinctAids_30M: int32(num(h, "distinct_aids_30m")),
		MeanGapS_30M:     numf(h, "mean_gap_s_30m", -1),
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

// merge: recent aids first (most recent first), then co-visitation (best first), then
// trending; no duplicates, at most k (eval/recall.py merge_channels). An aid found by
// several channels is listed once, tagged with all of them (Sources) and their scores.
func merge(recent []int64, covis []covisCand, trending []*pb.Candidate, k int) []*pb.Candidate {
	out := make([]*pb.Candidate, 0, k)
	byAid := make(map[int64]*pb.Candidate, k)
	for i := len(recent) - 1; i >= 0 && len(out) < k; i-- { // last_aids is oldest first
		if byAid[recent[i]] == nil {
			c := &pb.Candidate{Aid: recent[i], Source: pb.Source_SOURCE_RECENT,
				Sources: []pb.Source{pb.Source_SOURCE_RECENT}}
			byAid[c.Aid] = c
			out = append(out, c)
		}
	}
	for _, v := range covis { // keep scanning after out is full: overlaps still get tagged
		if c := byAid[v.aid]; c != nil {
			c.Sources = append(c.Sources, pb.Source_SOURCE_COVIS)
			c.CovisScore, c.CovisHits = v.score, v.hits
			continue
		}
		if len(out) < k {
			c := &pb.Candidate{Aid: v.aid, Source: pb.Source_SOURCE_COVIS,
				Sources: []pb.Source{pb.Source_SOURCE_COVIS}, CovisScore: v.score, CovisHits: v.hits}
			byAid[c.Aid] = c
			out = append(out, c)
		}
	}
	for _, t := range trending {
		if c := byAid[t.Aid]; c != nil {
			if c.Source != pb.Source_SOURCE_TRENDING && !hasSource(c, pb.Source_SOURCE_TRENDING) {
				c.Sources = append(c.Sources, pb.Source_SOURCE_TRENDING)
				c.Score = t.Score
			}
			continue
		}
		if len(out) < k {
			byAid[t.Aid] = t // shared with the cache: never modified, only read
			out = append(out, t)
		}
	}
	return out
}

func hasSource(c *pb.Candidate, s pb.Source) bool {
	for _, x := range c.Sources {
		if x == s {
			return true
		}
	}
	return false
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

// num / numf parse a hash field. A malformed value reads as the default instead of
// failing the request, but it is counted: corrupt data must not stay silent.
func num(h map[string]string, field string) int64 {
	v, err := strconv.ParseInt(h[field], 10, 64)
	if err != nil {
		parseErrors.WithLabelValues(field).Inc()
	}
	return v
}

func numf(h map[string]string, field string, def float64) float64 {
	v, err := strconv.ParseFloat(h[field], 64)
	if err != nil {
		parseErrors.WithLabelValues(field).Inc()
		return def
	}
	return v
}
