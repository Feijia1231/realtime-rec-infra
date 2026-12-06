package main

// Circuit breaker for Redis (design: docs/design-questions.md Q11).
// Without it, every request pays the full timeout while Redis is down.
//
//	closed    --threshold failures in a row-->  open
//	open      --cooldown passed-->               half-open: one probe request may try Redis
//	half-open --probe ok-->                      closed
//	half-open --probe failed-->                  open again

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
	probing  bool // half-open: a probe is in flight, everyone else stays off Redis
	onChange func(from, to breakerState)
}

func newBreaker(threshold int, cooldown time.Duration) *breaker {
	return &breaker{threshold: threshold, cooldown: cooldown, now: time.Now, onChange: func(_, _ breakerState) {}}
}

// allow reports whether this call may go to Redis.
func (b *breaker) allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case stateClosed:
		return true
	case stateOpen:
		if b.now().Sub(b.openedAt) < b.cooldown {
			return false
		}
		b.set(stateHalfOpen)
		b.probing = true
		return true // this caller is the probe
	default: // half-open
		if b.probing {
			return false
		}
		b.probing = true
		return true
	}
}

// record reports the result of a call that allow() let through.
// failed is true for timeouts and connection errors, not for a missing key.
func (b *breaker) record(failed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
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
		b.openedAt = b.now()
		if b.state != stateOpen {
			b.set(stateOpen)
		}
	}
}

func (b *breaker) set(to breakerState) {
	from := b.state
	b.state = to
	b.onChange(from, to)
}
