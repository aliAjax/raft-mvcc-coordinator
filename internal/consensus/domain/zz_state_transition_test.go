package domain

import "testing"

func TestStateTransitionAllowed(t *testing.T) {
	cases := []struct {
		name     string
		from, to State
		want     bool
	}{
		{"follower_to_candidate", Follower, Candidate, true},
		{"candidate_to_leader", Candidate, Leader, true},
		{"candidate_to_follower", Candidate, Follower, true},
		{"leader_to_follower", Leader, Follower, true},
		{"candidate_self_transition", Candidate, Candidate, false},
		{"leader_to_candidate", Leader, Candidate, false},
		{"follower_to_leader", Follower, Leader, false},
	}

	for _, tc := range cases {
		if got := TransitionAllowed(tc.from, tc.to); got != tc.want {
			t.Fatalf("%s: TransitionAllowed(%s, %s) = %v, want %v", tc.name, tc.from, tc.to, got, tc.want)
		}
	}

	if !ValidState(Follower) || !ValidState(Candidate) || !ValidState(Leader) {
		t.Fatalf("ValidState must accept all consensus states, got %v %v %v", ValidState(Follower), ValidState(Candidate), ValidState(Leader))
	}
	if ValidState("pre_candidate") {
		t.Fatalf("ValidState must reject unknown state")
	}
}
