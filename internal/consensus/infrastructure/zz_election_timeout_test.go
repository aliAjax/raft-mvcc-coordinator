package infrastructure

import (
	"testing"
	"time"
)

func TestElectionTimeoutTransitions(t *testing.T) {
	source := NewTimeoutSource(42)
	base := 200 * time.Millisecond
	wantCandidate := base + base/2

	source.SetCandidate(true)
	if got := source.Election(base); got != wantCandidate {
		t.Fatalf("candidate timeout = %s, want %s", got, wantCandidate)
	}

	source.SetCandidate(false)
	if got := source.Election(base); got < base || got > base+base/2 {
		t.Fatalf("follower timeout = %s, want interval [%s, %s]", got, base, base+base/2)
	}

	source.SetCandidate(true)
	if got := source.Election(base); got != wantCandidate {
		t.Fatalf("candidate timeout after transition = %s, want stable %s", got, wantCandidate)
	}
}
