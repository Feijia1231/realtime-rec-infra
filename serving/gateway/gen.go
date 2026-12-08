package main

// Generative channel in the gateway (design: docs/design-questions.md Q20, Q21).
// serving/genrec/consumer.py writes gen:{session_id} = {version: newest event seq the list
// reflects, aids: beam best first, beam: size}. The gateway only reads it.

// genList is the parsed gen:{session} hash; nil when the key does not exist.
type genList struct {
	version int64
	aids    []int64
}

func parseGen(h map[string]string) *genList {
	if len(h) == 0 {
		return nil
	}
	return &genList{version: num(h, "version"), aids: parseAids(h["aids"])}
}

// genStatus decides whether this request uses the list (Q21). A list older than the session
// features is stale: measured, a one-step-stale list ranks worse than none (clicks 0.3833 vs
// 0.3857 baseline), because the ranker trusts gen_rank. Then the request falls back to the
// baseline: co-visitation gets all its slots and the baseline ranker is used.
// The session's version comes from Spark (~1.3 s behind the event), the list's from the
// consumer (~0.16 s behind), so "list >= session" catches lists that missed known events;
// it cannot see an event that neither has written yet.
func genStatus(sessOK bool, sessFound bool, sessVersion int64, g *genList) string {
	switch {
	case !sessOK:
		return "no_session" // session unreadable or from the future: nothing to compare with
	case g == nil || len(g.aids) == 0:
		return "missing"
	case sessFound && g.version < sessVersion:
		return "stale"
	}
	return "used"
}
