package main

// Circuit breaker for Redis (design: docs/design-questions.md Q11).
// Without it, every request pays the full timeout while Redis is down.
//
//	closed    --threshold failures in a row-->  open
//	open      --cooldown passed-->               half-open: one probe request may try Redis
//	half-open --probe ok-->                      closed
//	half-open --probe failed-->                  open again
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

type breaker struct {
	threshold int           // consecutive failures that open the breaker
	cooldown  time.Duration // how long to stay open before probing
	now       func() time.Time

	mu       sync.Mutex
	state    breakerState
	failures int
	openedAt time.Time
	probing  bool   // half-open: a probe is in flight, everyone else stays off Redis
	gen      uint64 // bumped on every state change
	onChange func(from, to breakerState)
}

func newBreaker(threshold int, cooldown time.Duration) *breaker {
	return &breaker{threshold: threshold, cooldown: cooldown, now: time.Now, onChange: func(_, _ breakerState) {}}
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
	if !failed {
		b.failures = 0
		b.probing = false
		if b.state != stateClosed {
			b.set(stateClosed)
		}
		return
	}
	b.failures++
	if b.state == stateHalfOpen || b.failures >= b.threshold {
		b.probing = false
		b.failures = 0
		b.openedAt = b.now()
		b.set(stateOpen)
	}
}

func (b *breaker) set(to breakerState) {
	from := b.state
	b.state = to
	b.gen++
	b.onChange(from, to)
}
