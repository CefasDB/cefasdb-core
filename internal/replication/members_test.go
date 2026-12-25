package replication

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
)

// losesPower stops a server whose log is on a disk of its own. Only what waited for the disk is still there.
func (s *testServer) losesPower() {
	s.t.Helper()
	s.disk.SetIgnoreSyncs(true)
	s.stop()
	s.disk.ResetToSyncedState()
	s.disk.SetIgnoreSyncs(false)
}

// voters returns the members of the group, as this server knows them.
func (s *testServer) voters() (ids []string) {
	for _, server := range s.raft.raft.GetConfiguration().Configuration().Servers {
		ids = append(ids, string(server.ID))
	}
	slices.Sort(ids)
	return ids
}

func (s *testServer) wantVoters(when string, ids ...string) {
	s.t.Helper()
	if got := s.voters(); !slices.Equal(got, ids) {
		s.t.Errorf("%s: %s goes by the voters %v, want %v", when, s.id, got, ids)
	}
}

// TestCrashKeepsTheMembers: a crash of one node does not take a change of the members that the group has confirmed. With
// the old members that node could lead alone, or together with one that has left the group. All that the group has
// confirmed since would be lost.
func TestCrashKeepsTheMembers(t *testing.T) {
	servers := func(t *testing.T, n, first int) (all []*testServer) {
		addrs := freeAddrs(t, n)
		voters := map[string]string{}
		for i := range first {
			id := fmt.Sprintf("n%d", i)
			voters[id] = addrs[id]
		}
		for i := range n {
			s := &testServer{t: t, id: fmt.Sprintf("n%d", i), dir: t.TempDir(), addrs: voters, disk: vfs.NewStrictMem(), joins: i >= first}
			if s.joins {
				s.addrs = addrs
			}
			s.start(nil)
			t.Cleanup(func() {
				if s.raft != nil {
					s.stop()
				}
			})
			all = append(all, s)
		}
		return all
	}
	add := func(t *testing.T, leader, s *testServer) {
		t.Helper()
		if err := leader.raft.AddVoter(s.id, s.addrs[s.id], 10*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	remove := func(t *testing.T, leader, s *testServer) {
		t.Helper()
		if err := leader.raft.RemoveServer(s.id, 10*time.Second); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("the only voter gets another one, which leaves again", func(t *testing.T) {
		t.Parallel()
		all := servers(t, 2, 1)
		first, second := all[0], all[1]
		g := &group{t: t, all: all}
		g.write(5, first)
		add(t, first, second)
		second.line.cut(true)
		first.losesPower()
		first.start(nil)
		first.wantVoters("after n1 has come", "n0", "n1")
		second.line.cut(false)
		g.write(5, all...)
		g.same("with two voters")

		g.transfer(first)
		remove(t, first, second)
		first.losesPower()
		first.start(nil)
		first.wantVoters("after n1 has left", "n0")
		g.write(1, first)
	})

	t.Run("another node takes the place of one that is down", func(t *testing.T) {
		t.Parallel()
		all := servers(t, 4, 3)
		last := all[3]
		g := &group{t: t, all: all[:3]}
		g.write(5, g.all...)
		leader := g.leader(g.all...)
		i := slices.IndexFunc(g.all, func(s *testServer) bool { return s != leader })
		gone := g.all[i]
		gone.stop() // so nobody tells it that it leaves
		stays := g.all[slices.IndexFunc(g.all, func(s *testServer) bool { return s != leader && s != gone })]
		g.write(5, leader, stays)
		remove(t, leader, gone)
		add(t, leader, last)
		g.all = []*testServer{leader, stays, last}
		g.write(10, g.all...)

		for _, s := range []*testServer{stays, last} {
			s.line.cut(true)
		}
		leader.losesPower()
		leader.start(nil)
		gone.start(nil)
		want := leader.voters()
		if slices.Contains(want, gone.id) || !slices.Contains(want, last.id) {
			t.Errorf("after a crash %s goes by the voters %v: %s is one again", leader.id, want, gone.id)
		}
		for until := time.Now().Add(time.Second); time.Now().Before(until); time.Sleep(5 * time.Millisecond) { // several elections
			for _, s := range []*testServer{leader, gone} {
				if s.raft.IsLeader() {
					t.Fatalf("%s leads with the vote of a node that has left the group: %s", s.id, s.state())
				}
			}
		}
		for _, s := range []*testServer{stays, last} {
			s.line.cut(false)
		}
		if err := waitUntil(func() error {
			if s := g.leader(g.all...); s.lastWrite() < g.n {
				return errors.New("the leader lacks writes")
			}
			return nil
		}); err != nil {
			t.Error(err)
		}
		g.write(5, g.all...)
		g.same("without the node that has left")
	})
}

// TestNextLeadKeepsTheMembers: a leader has not told the others of a change of the members when it loses its lead, and
// another node writes something else in its place. Then the first one leads again. Now the change is certain once a majority
// has it, and the first entry of this lead. One of the majority crashes. If that takes this entry from it, it lets the other
// one lead, which has nothing of the change.
func TestNextLeadKeepsTheMembers(t *testing.T) {
	t.Parallel()
	s := newSimulation(2, 3, 1000)
	s.inHook = true // nothing else happens
	defer func() {
		for _, n := range s.nodes {
			n.stop()
		}
	}()
	first, both, other := s.nodes[0], s.nodes[1], s.nodes[2]
	leads := func(n *simNode, with ...*simNode) bool {
		n.setTerm(max(n.term, s.terms)) // it has heard of the last leader
		return n.elect(func(voter *simNode) bool { return slices.Contains(with, voter) })
	}
	copies := func(from *simNode, to ...*simNode) {
		for range 10 {
			for _, n := range to {
				from.replicate(n, 1)
			}
		}
	}
	if !leads(first, both, other) {
		t.Fatal("the first node does not lead")
	}
	copies(first, both, other)
	first.change()
	change := first.last
	if !leads(other, both) || !leads(first, both) {
		t.Fatal("one of the two does not lead")
	}
	copies(first, both)
	if first.committed.index != change.index || !both.history()[change] {
		t.Fatalf("the change %v is not certain: %v", change, first.committed)
	}
	both.crash(keepsAll, keepsDurable)
	both.start()
	if leads(other, both) {
		t.Errorf("%s leads without the change of the members", other.name())
	}
	if s.failed != "" {
		t.Error(s.failed)
	}
}

// TestCrashDuringTheFirstStart: Raft creates a group with two writes, and a crash comes in between. The next start must
// finish that, or else nobody ever leads.
func TestCrashDuringTheFirstStart(t *testing.T) {
	for _, voters := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d voters", voters), func(t *testing.T) {
			t.Parallel()
			addrs := freeAddrs(t, voters)
			g := &group{t: t}
			for i := range voters {
				s := &testServer{t: t, id: fmt.Sprintf("n%d", i), dir: t.TempDir(), addrs: addrs}
				s.start(func() { // what the first start has left
					logs, stable := newRaftStores(s.log.Raw(), true)
					_, err := openHistory(logs, stable, &testSnapshots{}, s.store.Raw())
					if err := errors.Join(err, stable.SetUint64([]byte("CurrentTerm"), 1)); err != nil {
						t.Fatal(err)
					}
				})
				defer s.stop()
				g.all = append(g.all, s)
			}
			g.write(3, g.all...)
			g.same("after the first start")
			for _, s := range g.all {
				if got := len(s.voters()); got != voters {
					t.Errorf("%s knows %d voters", s.id, got)
				}
			}
		})
	}
}

// TestNoSecondGroup: a node has heard of a leader, but it does not have an entry of the group yet. It must not create a
// group of its own.
func TestNoSecondGroup(t *testing.T) {
	t.Parallel()
	s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1)}
	s.start(func() {
		_, stable := newRaftStores(s.log.Raw(), true)
		if err := stable.SetUint64([]byte("CurrentTerm"), 2); err != nil {
			t.Fatal(err)
		}
	})
	defer s.stop()
	if last := s.raft.raft.LastIndex(); last > 0 || len(s.voters()) > 0 {
		t.Errorf("the node has created a group of %v, and has entry %d", s.voters(), last)
	}
}
