package main

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

// fakeLeader hands the lead only to one node, and only at one of the attempts.
type fakeLeader struct {
	to       string // "" for a lead that somebody else takes
	at       int
	behind   []string // cannot take the lead at first
	attempts []string
	lost     bool
}

func (l *fakeLeader) IsLeader() bool { return !l.lost }

func (l *fakeLeader) CanLead(id string) error {
	if i := slices.Index(l.behind, id); i >= 0 {
		l.behind = slices.Delete(l.behind, i, i+1)
		return errors.New(id + " does not answer")
	}
	return nil
}

func (l *fakeLeader) TransferLeadership(id, _ string, timeout time.Duration) error {
	if timeout <= 0 {
		return errors.New("without a limit")
	}
	l.attempts = append(l.attempts, id)
	if len(l.attempts) < l.at {
		return errors.New(id + " is behind")
	}
	l.lost = l.to == "" || l.to == id
	if l.to == id {
		return nil
	}
	return errors.New(id + " is down")
}

func TestTransferToAny(t *testing.T) {
	t.Parallel()
	peers := map[string]string{"n1": "a:1", "n2": "b:1", "n3": "c:1", "n4": ""}
	for _, tc := range []struct {
		name   string
		to     string
		at     int
		behind []string
		ids    []string
		want   []string // the attempts
		fails  bool
	}{
		{name: "the first one", to: "n2", ids: []string{"n1", "n2", "n3"}, want: []string{"n2"}},
		{name: "the first one is down", to: "n3", ids: []string{"n1", "n2", "n3"}, want: []string{"n2", "n3"}},
		{name: "a little later", to: "n2", at: 3, ids: []string{"n1", "n2", "n3"}, want: []string{"n2", "n3", "n2"}},
		{name: "the first one does not answer", to: "n3", behind: []string{"n2"}, ids: []string{"n1", "n2", "n3"}, want: []string{"n3"}},
		{name: "none answers at first", to: "n2", behind: []string{"n2", "n3"}, ids: []string{"n1", "n2", "n3"}, want: []string{"n2"}},
		{name: "another node leads already", ids: []string{"n1", "n2", "n3"}, want: []string{"n2"}},
		{name: "nobody else", ids: []string{"n1", "", "n4", "n5"}},
		{name: "all are down", to: "n9", ids: []string{"n2", "n3"}, fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := &fakeLeader{to: tc.to, at: tc.at, behind: tc.behind}
			start := time.Now()
			err := transferToAny(context.Background(), l, otherNodes("n1", tc.ids, peers), peers, 200*time.Millisecond)
			if (err != nil) != tc.fails {
				t.Errorf("error %v", err)
			}
			if took := time.Since(start); tc.fails && (took < 200*time.Millisecond || took > 5*time.Second) {
				t.Errorf("it took %v", took)
			}
			if !tc.fails && !slices.Equal(l.attempts, tc.want) {
				t.Errorf("attempts %v, want %v", l.attempts, tc.want)
			}
		})
	}
}
