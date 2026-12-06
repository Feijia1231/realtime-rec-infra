package main

import (
	"testing"
	"time"
)

func TestBreakerOpensProbesAndCloses(t *testing.T) {
	clock := time.Unix(0, 0)
	b := newBreaker(3, 2*time.Second)
	b.now = func() time.Time { return clock }

	for i := 0; i < 2; i++ {
		ok, g := b.allow()
		if !ok {
			t.Fatal("closed breaker must allow")
		}
		b.record(g, true)
	}
	if b.state != stateClosed {
		t.Fatal("2 failures < threshold 3: still closed")
	}
	_, g := b.allow()
	b.record(g, true)
	if ok, _ := b.allow(); b.state != stateOpen || ok {
		t.Fatal("3rd failure opens it, and an open breaker refuses")
	}

	clock = clock.Add(2 * time.Second)
	ok, probe := b.allow()
	if !ok {
		t.Fatal("after the cooldown one probe is allowed")
	}
	if ok, _ := b.allow(); ok {
		t.Fatal("only one probe at a time")
	}
	b.record(probe, true)
	if ok, _ := b.allow(); b.state != stateOpen || ok {
		t.Fatal("failed probe: open again for a full cooldown")
	}

	clock = clock.Add(2 * time.Second)
	_, probe = b.allow()
	b.record(probe, false)
	if ok, _ := b.allow(); b.state != stateClosed || !ok {
		t.Fatal("successful probe closes it")
	}
}

func TestBreakerSuccessResetsCount(t *testing.T) {
	b := newBreaker(3, time.Second)
	b.record(0, true)
	b.record(0, true)
	b.record(0, false) // failures must be consecutive
	b.record(0, true)
	b.record(0, true)
	if b.state != stateClosed {
		t.Fatal("non-consecutive failures must not open the breaker")
	}
}

func TestBreakerIgnoresLateResults(t *testing.T) {
	// Found under concurrent load: a request allowed while closed finished after the breaker
	// had opened, and its success closed the breaker without a probe (open -> closed).
	clock := time.Unix(0, 0)
	b := newBreaker(2, time.Second)
	b.now = func() time.Time { return clock }
	_, early := b.allow() // in flight while the breaker opens
	_, g := b.allow()
	b.record(g, true)
	_, g = b.allow()
	b.record(g, true) // opens
	b.record(early, false)
	if b.state != stateOpen {
		t.Fatal("a late success must not close an open breaker")
	}
	clock = clock.Add(500 * time.Millisecond)
	b.record(early, true)
	clock = clock.Add(600 * time.Millisecond)
	if ok, _ := b.allow(); !ok || b.state != stateHalfOpen {
		t.Fatal("a late failure must not extend the open period")
	}
}
