package main

import (
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time      { return c.t }
func (c *fakeClock) add(d time.Duration) { c.t = c.t.Add(d) }
func testBreaker() (*breaker, *fakeClock) {
	clk := &fakeClock{t: time.Unix(1000, 0)}
	b := newBreaker(0.5, 20, time.Second, time.Second)
	b.now = clk.now
	return b, clk
}

// call runs one allowed call; returns false if the breaker refused it.
func call(b *breaker, failed bool) bool {
	ok, g := b.allow()
	if ok {
		b.record(g, failed)
	}
	return ok
}

func TestBreakerIgnoresShortBurst(t *testing.T) {
	// The concurrency test: ~0.2% slow calls, sometimes several in a row.
	b, clk := testBreaker()
	for i := 0; i < 1000; i++ {
		call(b, false)
		clk.add(time.Millisecond)
	}
	for i := 0; i < 5; i++ {
		call(b, true)
	}
	if b.state != stateClosed {
		t.Fatal("5 failures among ~1000 calls must not open the breaker")
	}
}

func TestBreakerOpensOnHighFailureRatio(t *testing.T) {
	b, _ := testBreaker()
	for i := 0; i < 10; i++ {
		call(b, false)
	}
	for i := 0; i < 9; i++ {
		call(b, true)
	}
	if b.state != stateClosed {
		t.Fatal("19 calls < minCalls 20: not enough evidence yet")
	}
	call(b, true) // 10 of 20 failed = 50%
	if b.state != stateOpen {
		t.Fatal("50% of 20 calls failed: must open")
	}
	if call(b, false) {
		t.Fatal("an open breaker refuses")
	}
}

func TestBreakerOldFailuresLeaveTheWindow(t *testing.T) {
	b, clk := testBreaker()
	for i := 0; i < 15; i++ {
		call(b, true)
	}
	clk.add(1100 * time.Millisecond) // those 15 failures are now older than the window
	for i := 0; i < 15; i++ {
		call(b, false)
	}
	for i := 0; i < 5; i++ {
		call(b, true)
	}
	if b.state != stateClosed {
		t.Fatal("only 5 of the last 20 calls failed")
	}
}

func TestBreakerProbe(t *testing.T) {
	b, clk := testBreaker()
	for i := 0; i < 20; i++ {
		call(b, true)
	}
	clk.add(time.Second)
	ok, probe := b.allow()
	if !ok || b.state != stateHalfOpen {
		t.Fatal("after the cooldown one probe is allowed")
	}
	if ok, _ := b.allow(); ok {
		t.Fatal("only one probe at a time")
	}
	b.record(probe, true)
	if b.state != stateOpen || call(b, false) {
		t.Fatal("failed probe: open again for a full cooldown")
	}
	clk.add(time.Second)
	_, probe = b.allow()
	b.record(probe, false)
	if b.state != stateClosed || !call(b, false) {
		t.Fatal("successful probe closes it")
	}
}

func TestBreakerIgnoresLateResults(t *testing.T) {
	// Found under concurrent load: a request allowed while closed finished after the breaker
	// had opened, and its success closed the breaker without a probe (open -> closed).
	b, clk := testBreaker()
	_, early := b.allow() // in flight while the breaker opens
	for i := 0; i < 20; i++ {
		call(b, true)
	}
	b.record(early, false)
	if b.state != stateOpen {
		t.Fatal("a late success must not close an open breaker")
	}
	clk.add(500 * time.Millisecond)
	b.record(early, true)
	clk.add(600 * time.Millisecond)
	if ok, _ := b.allow(); !ok || b.state != stateHalfOpen {
		t.Fatal("a late failure must not extend the open period")
	}
}
