package replication

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"
)

// TestCanLead asks whether a node can take over the lead, by what the leader last heard
// of it. TransferLeadership waits until the node can. Here no such node exists, so the
// transfer itself fails.
func TestCanLead(t *testing.T) {
	state, err := pebble.Open("state", &pebble.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	const election, timeout = 100 * time.Millisecond, time.Second
	d, err := Open(context.Background(), Config{
		Path: t.TempDir(), SelfID: "n0", BindAddr: "127.0.0.1:0", Bootstrap: true, PeerAddrs: map[string]string{"n0": "127.0.0.1:0"},
		HeartbeatMS: 50, ElectionMS: int(election / time.Millisecond), LeaderLeaseMS: 50, CommitMS: 10, LogOutput: io.Discard,
	}, state)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for end := time.Now().Add(10 * time.Second); !d.IsLeader(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("no leader")
		}
	}
	term, last := d.Term(), d.raft.LastIndex()
	ready := follower{term: term, has: last}
	for _, c := range []struct {
		name          string
		first, second follower
		can, begins   bool
	}{
		{"up to date", ready, ready, true, true},
		{"a little behind", follower{term: term, has: last - 1}, ready, true, true},
		{"not heard of yet", follower{}, ready, false, true},
		{"up to date in an earlier term", follower{term: term - 1, has: last}, ready, false, true},
		{"refuses entries at first", follower{term: term, has: last, fails: true}, ready, false, true},
		{"does not answer", follower{term: term, fails: true}, follower{term: term, fails: true}, false, false},
		{"never heard of", follower{}, follower{}, false, false},
	} {
		id := hraft.ServerID(c.name)
		d.trans.setFollower(id, c.first)
		if err := d.CanLead(c.name); (err == nil) != c.can || err != nil && !errors.Is(err, ErrFollowerBehind) {
			t.Errorf("%s: %v, want can=%v", c.name, err, c.can)
		}
		time.AfterFunc(2*election, func() { d.trans.setFollower(id, c.second) })
		want, start := ErrFollowerBehind, time.Now()
		if c.begins {
			want = ErrTransferFailed
		}
		if err := d.TransferLeadership(c.name, "127.0.0.1:1", timeout); !errors.Is(err, want) {
			t.Errorf("%s: transfer: %v, want %v", c.name, err, want)
		}
		if took := time.Since(start); c.begins != (took < timeout) || took > timeout+5*time.Second {
			t.Errorf("%s: the transfer took %v", c.name, took)
		}
	}

	// A node that needs rows, or members of the group, would only give the lead back. It gets it if this one needs more.
	d.trans.setFollower("needs", ready)
	for _, c := range []struct {
		misled bool // this node goes by the wrong members itself
		said   heard
		can    bool
	}{
		{false, heard{term: term, needs: noNeed}, true},
		{false, heard{term: term, needs: needMembers}, false},
		{false, heard{term: term, needs: needRows}, false},
		{false, heard{term: term - 1, needs: needRows}, true},
		{true, heard{term: term, needs: noNeed}, true},
		{true, heard{term: term, needs: needMembers}, false},
		{true, heard{term: term, needs: needRows}, false},
	} {
		d.fsm.misled.Store(c.misled)
		d.trans.mu.Lock()
		if d.trans.heard == nil {
			d.trans.heard = make(map[hraft.ServerID]heard)
		}
		d.trans.heard["needs"] = c.said
		d.trans.mu.Unlock()
		if err := d.CanLead("needs"); (err == nil) != c.can || err != nil && !errors.Is(err, ErrFollowerBehind) {
			t.Errorf("this node goes by the wrong members: %v, the other one has said %+v: %v, want can=%v", c.misled, c.said, err, c.can)
		}
	}
	d.fsm.misled.Store(false)
}
