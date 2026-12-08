package main

// Request-time feature rules (design: docs/design-questions.md Q11).
// Pure functions: no Redis, no clock, so they are unit-tested directly.

import (
	"encoding/binary"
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
		LastAids:         lastAids(h),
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

// channels feeding one request, in merge priority order (eval/recall.py merge_channels,
// offline/backfill.py session_rows).
type channels struct {
	recent   []int64         // last_aids, oldest first (merged most recent first)
	covis    []covisCand     // best first, already cut to its slots
	gen      []int64         // best first, already cut to the quota
	trending []*pb.Candidate // shared with the trending cache: read only
}

// merge: recent, co-visitation, generative, trending; no duplicates, at most k. An aid found
// by several channels is listed once, tagged with all of them (Sources); every list is
// scanned to the end so overlaps are tagged even after the response is full.
func merge(ch channels, k int) []*pb.Candidate {
	out := make([]*pb.Candidate, 0, k)
	byAid := make(map[int64]*pb.Candidate, k)
	add := func(aid int64, src pb.Source) *pb.Candidate {
		if c := byAid[aid]; c != nil {
			if !hasSource(c, src) {
				c.Sources = append(c.Sources, src)
			}
			return c
		}
		if len(out) >= k {
			return nil
		}
		c := &pb.Candidate{Aid: aid, Source: src, Sources: []pb.Source{src}}
		byAid[aid] = c
		out = append(out, c)
		return c
	}
	for i := len(ch.recent) - 1; i >= 0; i-- {
		add(ch.recent[i], pb.Source_SOURCE_RECENT)
	}
	for _, v := range ch.covis {
		add(v.aid, pb.Source_SOURCE_COVIS)
	}
	for _, a := range ch.gen {
		add(a, pb.Source_SOURCE_GEN)
	}
	for _, t := range ch.trending { // a new Candidate: the cached one is never modified
		if c := add(t.Aid, pb.Source_SOURCE_TRENDING); c != nil && c.Score == 0 {
			c.Score = t.Score
		}
	}
	return out
}

// annotate sets the per-candidate scores the ranker needs, whichever channel brought the
// candidate: co-visitation score / hits (0 if unscored) and rank in the generative beam.
func annotate(cands []*pb.Candidate, covis map[int64]*covisCand, beam []int64) {
	rank := make(map[int64]int32, len(beam))
	for i, a := range beam {
		if _, dup := rank[a]; !dup {
			rank[a] = int32(i)
		}
	}
	for _, c := range cands {
		if v := covis[c.Aid]; v != nil {
			c.CovisScore, c.CovisHits = v.score, v.hits
		}
		if r, ok := rank[c.Aid]; ok {
			c.GenRank = &r
		}
	}
}

func hasSource(c *pb.Candidate, s pb.Source) bool {
	for _, x := range c.Sources {
		if x == s {
			return true
		}
	}
	return false
}

// histEvent is one of the session's last 100 events (Q23), oldest first in sess:{id} ev.
type histEvent struct {
	aid int64
	typ int32
	ts  int64
}

const evSize = 13 // little-endian int32 aid, uint8 type, int64 ts (streaming/features/session_features.py EV)

func parseEvents(v string) []histEvent {
	b := []byte(v)
	out := make([]histEvent, 0, len(b)/evSize)
	for i := 0; i+evSize <= len(b); i += evSize {
		out = append(out, histEvent{
			aid: int64(int32(binary.LittleEndian.Uint32(b[i:]))),
			typ: int32(b[i+4]),
			ts:  int64(binary.LittleEndian.Uint64(b[i+5:])),
		})
	}
	return out
}

// lastAids: the last 20 aids, oldest first. From ev since Q23; keys written before carry
// last_aids instead.
func lastAids(h map[string]string) []int64 {
	v, ok := h["ev"]
	if !ok {
		return parseAids(h["last_aids"])
	}
	ev := parseEvents(v)
	if len(ev) > recentSlots {
		ev = ev[len(ev)-recentSlots:]
	}
	out := make([]int64, len(ev))
	for i, e := range ev {
		out[i] = e.aid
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
