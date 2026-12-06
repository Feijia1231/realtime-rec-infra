package main

// Circuit breaker for Redis (design: docs/design-questions.md Q11).
// Without it, every request pays the full timeout while Redis is down.
//
//	closed    --failure ratio >= ratio over the last window (and >= minCalls calls)-->  open
//	open      --cooldown passed-->   half-open: one probe request may try Redis
//	half-open --probe ok-->          closed
//	half-open --probe failed-->      open again
//
// Why a ratio and not "N failures in a row": with many requests in flight, a short burst
// of slow calls (0.2% of calls measured over 10 ms under load) easily makes 5 in a row and
// opened the breaker for a whole second of healthy traffic. A dead Redis fails ~100%.
//
// Results are tied to the state they were allowed in (a generation number): a request let
// through while closed that finishes after the breaker opened is a late result about the
// past and is ignored, success or failure. Only the probe decides half-open.

import (
	"sync"
	"time"
)

type breakerState int

const (
	stateClosed breakerState = iota
	stateOpen
	stateHalfOpen
)

func (s breakerState) String() string {
	return [...]string{"closed", "open", "half_open"}[s]
}

const breakerBuckets = 10 // the window is counted in 10 slices, so old calls drop out smoothly

type bucket struct {
	slot         int64 // which slice of time this bucket currently counts
	calls, fails int
}

type breaker struct {
	ratio    float64       // open when fails/calls >= ratio ...
	minCalls int           // ... over at least this many calls ...
	window   time.Duration // ... in the last window
	cooldown time.Duration // how long to stay open before probing
	now      func() time.Time

	mu       sync.Mutex
	state    breakerState
	buckets  [breakerBuckets]bucket
	openedAt time.Time
	probing  bool   // half-open: a probe is in flight, everyone else stays off Redis
	gen      uint64 // bumped on every state change
	onChange func(from, to breakerState)
}

func newBreaker(ratio float64, minCalls int, window, cooldown time.Duration) *breaker {
	return &breaker{ratio: ratio, minCalls: minCalls, window: window, cooldown: cooldown,
		now: time.Now, onChange: func(_, _ breakerState) {}}
}

// allow reports whether this call may go to Redis, and the generation to pass to record.
func (b *breaker) allow() (bool, uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case stateClosed:
		return true, b.gen
	case stateOpen:
		if b.now().Sub(b.openedAt) < b.cooldown {
			return false, 0
		}
		b.set(stateHalfOpen)
		b.probing = true
		return true, b.gen // this caller is the probe
	default: // half-open
		if b.probing {
			return false, 0
		}
		b.probing = true
		return true, b.gen
	}
}

// record reports the result of a call that allow() let through in generation gen.
// failed is true for timeouts and connection errors, not for a missing key.
func (b *breaker) record(gen uint64, failed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if gen != b.gen { // late result from an earlier state
		return
	}
	if b.state == stateHalfOpen { // the probe decides
		b.probing = false
		if failed {
			b.openedAt = b.now()
			b.set(stateOpen)
		} else {
			b.set(stateClosed)
		}
		return
	}

	// closed: count the call in the current slice of the window
	slice := b.window / breakerBuckets
	slot := b.now().UnixNano() / int64(slice)
	bk := &b.buckets[slot%breakerBuckets]
	if bk.slot != slot {
		*bk = bucket{slot: slot}
	}
	bk.calls++
	if !failed {
		return
	}
	bk.fails++
	calls, fails := 0, 0
	for _, x := range b.buckets {
		if x.slot > slot-breakerBuckets { // only slices inside the window
			calls += x.calls
			fails += x.fails
		}
	}
	if calls >= b.minCalls && float64(fails) >= b.ratio*float64(calls) {
		b.openedAt = b.now()
		b.set(stateOpen)
	}
}

func (b *breaker) set(to breakerState) {
	from := b.state
	b.state = to
	b.gen++
	if to != stateClosed {
		b.buckets = [breakerBuckets]bucket{} // a fresh window after every recovery
	}
	b.onChange(from, to)
}
