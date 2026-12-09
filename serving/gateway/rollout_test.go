package main

import "testing"

func TestArmIsStableAndMonotonic(t *testing.T) {
	for sid := int64(0); sid < 20000; sid++ {
		if armOf(sid, 10) != armOf(sid, 10) {
			t.Fatalf("session %d changed arm at the same pct", sid)
		}
		// a session in treatment stays there as the rollout grows
		for _, p := range [][2]int{{1, 10}, {10, 50}, {50, 100}} {
			if armOf(sid, p[0]) == "treatment" && armOf(sid, p[1]) != "treatment" {
				t.Fatalf("session %d left treatment going from %d%% to %d%%", sid, p[0], p[1])
			}
		}
	}
	if armOf(7, 0) != "control" || armOf(7, 100) != "treatment" {
		t.Fatal("0% must be all control, 100% all treatment")
	}
}

func TestArmShare(t *testing.T) {
	const n = 200000
	for _, pct := range []int{1, 10, 50} {
		got := 0
		for sid := int64(0); sid < n; sid++ {
			if armOf(sid, pct) == "treatment" {
				got++
			}
		}
		share := float64(got) / n * 100
		if share < float64(pct)*0.9 || share > float64(pct)*1.1 {
			t.Fatalf("pct %d: %.2f%% of sessions in treatment", pct, share)
		}
	}
}

func TestNoFlagMeansEveryoneTreated(t *testing.T) {
	var f *flagStore
	if f.get(nil) != 100 || (&flagStore{}).get(nil) != 100 {
		t.Fatal("without a flag key the channel must be on for everyone (behaviour before Q29)")
	}
}
