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
		if !b.allow() {
			t.Fatal("closed breaker must allow")
		}
		b.record(true)
	}
	if b.state != stateClosed {
		t.Fatal("2 failures < threshold 3: still closed")
	}
	b.allow()
	b.record(true)
	if b.state != stateOpen || b.allow() {
		t.Fatal("3rd failure opens it, and an open breaker refuses")
	}

	clock = clock.Add(2 * time.Second)
	if !b.allow() {
		t.Fatal("after the cooldown one probe is allowed")
	}
	if b.allow() {
		t.Fatal("only one probe at a time")
	}
	b.record(true)
	if b.state != stateOpen || b.allow() {
		t.Fatal("failed probe: open again for a full cooldown")
	}

	clock = clock.Add(2 * time.Second)
	b.allow()
	b.record(false)
	if b.state != stateClosed || !b.allow() {
		t.Fatal("successful probe closes it")
	}
}

func TestBreakerSuccessResetsCount(t *testing.T) {
	b := newBreaker(3, time.Second)
	b.record(true)
	b.record(true)
	b.record(false) // failures must be consecutive
	b.record(true)
	b.record(true)
	if b.state != stateClosed {
		t.Fatal("non-consecutive failures must not open the breaker")
	}
}
