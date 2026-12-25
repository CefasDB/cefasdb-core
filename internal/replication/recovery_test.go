package replication

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
)

// A crash can take the last entries of the log from most voters, while another one has applied
// them. TestSimulation has all kinds of such histories, but only a small model of Raft. These
// are the most important of them with real nodes.

// A group is three voters.
type group struct {
	t   testing.TB
	all []*testServer
	n   uint64 // the last write

	// See loseEnd.
	losesToo func(leader *testServer)
	onlyLog  bool
}

func startGroup(t testing.TB, trailing uint64, strict bool) *group {
	t.Helper()
	g, addrs := &group{t: t}, freeAddrs(t, 3)
	t.TempDir() // the first one, so that the nodes stop before the directories go
	t.Cleanup(func() {
		for _, s := range g.all {
			if s.raft != nil {
				s.stop()
			}
		}
	})
	for i := range len(addrs) {
		s := &testServer{t: t, id: fmt.Sprintf("n%d", i), dir: t.TempDir(), addrs: addrs, trailing: trailing}
		if strict {
			s.disk = vfs.NewStrictMem()
		}
		s.start(nil)
		g.all = append(g.all, s)
	}
	return g
}

func (g *group) leader(of ...*testServer) (leader *testServer) {
	g.t.Helper()
	if err := waitUntil(func() error {
		for _, s := range of {
			if s.raft != nil && s.raft.IsLeader() {
				leader = s
				return nil
			}
		}
		return ErrNotLeader
	}); err != nil {
		g.t.Fatal(err)
	}
	return leader
}

// write waits until each of some nodes has the writes.
func (g *group) write(count int, on ...*testServer) {
	g.t.Helper()
	for range count {
		g.n++
		if err := waitUntil(func() error { return g.leader(on...).write(g.n) }); err != nil {
			g.t.Fatalf("write %d: %v", g.n, err)
		}
	}
	for _, s := range on {
		if err := waitUntil(func() error {
			if got := s.lastWrite(); got != g.n {
				return fmt.Errorf("%s has write %d, not %d: %s", s.id, got, g.n, s.state())
			}
			return nil
		}); err != nil {
			g.t.Fatal(err)
		}
	}
}

// same waits until all nodes answer reads, and with the same rows.
func (g *group) same(what string) {
	g.t.Helper()
	if err := waitUntil(func() error {
		want := g.all[0].contents()
		for _, s := range g.all {
			if got := s.contents(); s.lastWrite() != g.n || !maps.Equal(got, want) {
				return fmt.Errorf("%s has write %d of %d, and other rows than %s: %v; %s", s.id, s.lastWrite(), g.n, g.all[0].id, !maps.Equal(got, want), s.state())
			}
		}
		return nil
	}); err != nil {
		g.t.Fatalf("%s: %v", what, err)
	}
	checkTestRows(g.t, what, g.all[0].contents())
}

func (g *group) transfer(to *testServer) {
	g.t.Helper()
	if err := waitUntil(func() error {
		if to.raft.IsLeader() {
			return nil
		}
		// This is the call of the library, which also gives the lead to a node that the servers would not choose:
		// some tests want that. But it can end with a leader that refuses all writes for good, if it reaches the
		// node late and loses the lead meanwhile. So the leader first waits a little until it has heard from the node.
		leader := g.leader(g.all...)
		for until := time.Now().Add(2 * time.Second); leader.raft.confirms(to.id) != nil && time.Now().Before(until); {
			time.Sleep(5 * time.Millisecond)
		}
		err := leader.raft.raft.LeadershipTransferToServer(hraft.ServerID(to.id), hraft.ServerAddress(to.addrs[to.id])).Error()
		return cmp.Or(err, ErrNotLeader) // it leads a moment later
	}); err != nil {
		g.t.Fatalf("%s does not get the lead: %v", to.id, err)
	}
}

// loseEnd lets the leader and one more crash, which lose the last writes. The third has a snapshot
// with these, or with onlyLog just its log. It returns the two, which are down, and the third, which
// hears of nobody.
func (g *group) loseEnd(before, lost int) (two []*testServer, third *testServer) {
	g.t.Helper()
	g.write(before, g.all...)
	leader := g.leader(g.all...)
	rest := slices.DeleteFunc(slices.Clone(g.all), func(s *testServer) bool { return s == leader })
	two, third = []*testServer{leader, rest[0]}, rest[1]
	dirs := map[*testServer]string{}
	for _, s := range two {
		dirs[s] = g.t.TempDir()
		s.copyFiles(filesOfStore, dirs[s])
		s.copyFiles(filesOfLog, dirs[s])
	}
	if g.losesToo != nil {
		g.losesToo(leader)
	}
	g.write(lost, g.all...)
	if !g.onlyLog {
		third.takeSnapshot()
	}
	third.line.cut(true)
	for _, s := range two {
		s.crash(dirs[s])
	}
	return two, third
}

// TestSnapshotOfTheLostEnd: nothing that the third voter has leads to what the group goes on with.
// Its log begins before the lost writes, or only after some of them: then Raft cannot even take
// the entries of the others. It must refuse reads until it gets the rows of the leader, and it must
// get them also if nobody writes any more.
func TestSnapshotOfTheLostEnd(t *testing.T) {
	for _, trailing := range []uint64{60, 10} {
		for _, restarts := range []bool{false, true} {
			for _, quiet := range []bool{false, true} {
				t.Run(fmt.Sprintf("%d entries stay, restarts %v, quiet %v", trailing, restarts, quiet), func(t *testing.T) {
					t.Parallel()
					g := startGroup(t, trailing, false)
					two, third := g.loseEnd(80, 30)
					if restarts {
						third.stop()
					}
					for _, s := range two {
						s.start(nil)
					}
					g.write(5, two...) // the others lost writes 81 to 110
					if restarts {
						third.start(nil)
					} else {
						third.line.cut(false)
					}
					third.read("the node that lost its rows", 80)
					if !quiet {
						g.write(20, two...)
					}
					g.same("after the crash")

					// It is as good as any other now: a node with a new disk gets everything from it.
					g.transfer(third)
					empty := two[0]
					empty.stop()
					empty.dir = t.TempDir()
					empty.start(nil)
					g.same("a new disk")
					third.stop()
					third.start(nil)
					g.write(5, g.all...)
					g.same("in the end")
				})
			}
		}
	}
}

// TestSettledInAQuietGroup: the third voter gets the rows of the leader, and nobody writes after that. Raft passes on
// nothing there before the group has as many entries again as it had before the crash. So the leader makes its log that
// long. Otherwise the store of the third would stay in doubt, and the node would take no snapshot.
func TestSettledInAQuietGroup(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 60, false)
	two, third := g.loseEnd(80, 30)
	for _, s := range two {
		s.start(nil)
	}
	g.write(5, two...)
	third.line.cut(false)
	g.same("after the crash")
	if err := waitUntil(func() error {
		if third.raft.fsm.inDoubt() {
			return errors.New(third.state())
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
}

// needsRows returns a node that needs the rows of the two others, and the leader of these. They do
// not send any before the test ends what they believe to be sending.
func (g *group) needsRows() (leader, third *testServer, two []*testServer) {
	g.t.Helper()
	two, third = g.loseEnd(80, 30)
	for _, s := range two {
		s.start(nil)
		if !s.raft.sent.begin(rowsRequest{from: hraft.ServerID(third.id), sent: time.Now()}) {
			g.t.Fatal("somebody asked for rows already")
		}
	}
	g.write(5, two...)
	third.line.cut(false)
	if err := waitUntil(func() error {
		if !third.raft.fsm.needsRows() {
			return errors.New("it needs no rows")
		}
		return nil
	}); err != nil {
		g.t.Fatal(err)
	}
	return g.leader(two...), third, two
}

func (s *testServer) rowsRequest(from *testServer) rowsRequest {
	return rowsRequest{from: hraft.ServerID(from.id), addr: hraft.ServerAddress(from.addrs[from.id]), heartbeat: &hraft.AppendEntriesRequest{
		RPCHeader: hraft.RPCHeader{ProtocolVersion: hraft.ProtocolVersionMax, ID: []byte(s.id), Addr: []byte(s.addrs[s.id])},
		Term:      s.raft.Term(),
	}}
}

// TestLeaderWithoutRows: the third voter leads before it has got the rows. It gives the lead to
// one that has them.
func TestLeaderWithoutRows(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 60, false)
	_, third, two := g.needsRows()
	g.transfer(third)
	if leader := g.leader(two...); third.raft.IsLeader() {
		t.Errorf("%s and %s lead", leader.id, third.id)
	}
	g.write(5, two...) // so the group works without it
	if got := third.lastWrite(); got != 0 {
		t.Errorf("nobody sent rows to %s, and it answers reads with write %d: %s", third.id, got, third.state())
	}
	for _, s := range two {
		s.raft.sent.end(hraft.ServerID(third.id), nil)
	}
	g.same("in the end")

	leader := g.leader(two...)
	gave := func() rowsAt {
		leader.raft.trans.gave.mu.Lock()
		defer leader.raft.trans.gave.mu.Unlock()
		return leader.raft.trans.gave.to[hraft.ServerID(third.id)]
	}
	if err := waitUntil(func() error {
		if rows := gave(); rows.term != leader.raft.Term() || rows.last.index == 0 {
			return fmt.Errorf("%s has sent rows to %s, but knows only of %+v", leader.id, third.id, rows)
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
	if err := waitUntil(func() error {
		if said := leader.raft.trans.lastHeard(hraft.ServerID(third.id)); said.needs != noNeed {
			return fmt.Errorf("%s has not said yet that it needs no rows any more", third.id)
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
	installs := third.raft.fsm.installs.Load()
	if err := leader.raft.sendRows(leader.rowsRequest(third)); !errors.Is(err, errNoNeed) {
		t.Errorf("%s gets rows that it does not need: %v", third.id, err)
	}
	if got := third.raft.fsm.installs.Load(); got != installs {
		t.Errorf("%s got %d snapshots, want %d", third.id, got, installs)
	}
}

// TestLeaderWithAPartOfTheRows: the stores of all voters need the rows of another one. That of the leader has only a part
// of a snapshot, so it cannot keep what it has. The others have more, and one of them must get the lead.
func TestLeaderWithAPartOfTheRows(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, false)
	g.write(10, g.all...)
	leader := g.leader(g.all...)
	others := slices.DeleteFunc(slices.Clone(g.all), func(s *testServer) bool { return s == leader })
	// A leader sends its rows at once to a follower that needs them. On a slow computer it had done so before the test
	// saw that they needed them, and so before it lost a part of its own. So it sends none until then.
	for _, s := range others {
		if !leader.raft.sent.begin(rowsRequest{from: hraft.ServerID(s.id), sent: time.Now()}) {
			t.Fatal("somebody has asked for rows already")
		}
		s.raft.LosesRowsForTest()
	}
	g.hearsThatTheyNeedRows(leader, others)
	leader.raft.fsm.mu.Lock()
	leader.raft.fsm.last = mark{}
	leader.raft.fsm.mu.Unlock()
	leader.raft.LosesRowsForTest()
	for _, s := range others {
		leader.raft.sent.end(hraft.ServerID(s.id), errNoNeed)
	}
	g.same("nobody writes")
	g.write(5, g.all...)
	g.same("in the end")
}

// TestNobodyHasTheRows: the stores of all voters need the rows of another one. The leader waits for
// each of them to say so. Then it keeps the rows that it has, and the others get these.
func TestNobodyHasTheRows(t *testing.T) {
	for _, told := range []bool{true, false} {
		t.Run(fmt.Sprintf("the silent voter has told the leader that it needs none: %v", told), func(t *testing.T) {
			t.Parallel()
			g := startGroup(t, 0, false)
			g.write(10, g.all...)
			leader := g.leader(g.all...)
			others := slices.DeleteFunc(slices.Clone(g.all), func(s *testServer) bool { return s == leader })
			silent, second := others[0], others[1]
			hears := func(from *testServer, needs bool) {
				t.Helper()
				if err := waitUntil(func() error {
					if said := leader.raft.trans.lastHeard(hraft.ServerID(from.id)); said.term != leader.raft.Term() || (said.needs == needRows) != needs {
						return fmt.Errorf("%s has said %+v in term %d", from.id, said, leader.raft.Term())
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			hears(silent, false)
			silent.line.cut(true)
			if !told {
				g.transfer(second)
				leader, second = second, leader
			}
			var waits, keeps atomic.Bool
			loses := func(s *testServer) {
				f := s.raft.fsm
				f.mu.Lock()
				f.out = lineWriter(func(line string) {
					waits.Store(waits.Load() || strings.Contains(line, "It waits for ["+silent.id+"]"))
					keeps.Store(keeps.Load() || strings.Contains(line, "no voter has better rows"))
				})
				f.mu.Unlock()
				s.raft.LosesRowsForTest()
			}
			if !leader.raft.sent.begin(rowsRequest{from: hraft.ServerID(second.id), sent: time.Now()}) {
				t.Fatal("somebody has asked for rows already") // it gets none before the leader has lost its own: see TestLeaderWithAPartOfTheRows
			}
			loses(silent)
			loses(second)
			hears(second, true)
			loses(leader)
			leader.raft.sent.end(hraft.ServerID(second.id), errNoNeed)
			if err := waitUntil(func() error {
				if !waits.Load() {
					return errors.New("the leader does not say what it waits for")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			for _, s := range g.all {
				if got := s.lastWrite(); got != 0 {
					t.Errorf("%s answers reads with write %d: %s", s.id, got, s.state())
				}
			}
			if keeps.Load() {
				t.Error("a leader keeps its rows, but one voter does not answer")
			}
			silent.line.cut(false)
			g.same("nobody writes")
			g.write(5, g.all...)
			g.same("in the end")
			if !keeps.Load() {
				t.Error("no leader said that it keeps its rows")
			}
		})
	}
}

type lineWriter func(line string)

func (w lineWriter) Write(line []byte) (int, error) {
	w(string(line))
	return len(line), nil
}

// TestMembersChange: the group gets a new member while a snapshot is on its way to a node that needs
// rows. The log of the node knows of the member already, but the snapshot does not. The node must
// not forget the member: if it leads later, it could commit writes without a majority.
func TestMembersChange(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 60, false)
	leader, third, two := g.needsRows()
	taken := leader.raft.raft.Snapshot()
	if err := taken.Error(); err != nil {
		t.Fatal(err)
	}
	before, rows, err := taken.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	change := leader.raft.raft.AddNonvoter("reader", "127.0.0.1:1", 0, 5*time.Second)
	if err := change.Error(); err != nil {
		t.Fatal(err)
	}
	members := func(when string) error {
		if got := third.raft.raft.GetConfiguration().Configuration().Servers; len(got) != 4 {
			return fmt.Errorf("%s: %s knows of the members %v", when, third.id, got)
		}
		return nil
	}
	if err := waitUntil(func() error { return members("before") }); err != nil {
		t.Fatal(err)
	}
	if err := leader.raft.send(leader.rowsRequest(third), before, rows); err == nil {
		t.Errorf("%s takes a snapshot from before the change", third.id)
	}
	if err := members("after the snapshot"); err != nil { // its file is there now, so it can help the store
		t.Error(err)
	}
	for _, s := range two {
		s.raft.sent.end(hraft.ServerID(third.id), nil)
	}
	g.same("in the end")
	if err := members("in the end"); err != nil {
		t.Error(err)
	}
}

// TestLostChangeOfTheMembers: two voters crash, and lose that the group got a new member. Raft on the
// third still goes by that, even when it has lost the entry, too. It must not write that into its
// snapshot, but the members that its log has, and get those of the others.
func TestLostChangeOfTheMembers(t *testing.T) {
	for _, leads := range []string{"never", "before it finds out", "after that"} {
		t.Run("it leads "+leads, func(t *testing.T) {
			t.Parallel()
			g := startGroup(t, 0, false)
			g.losesToo = func(leader *testServer) {
				if err := leader.raft.raft.AddNonvoter("reader", "127.0.0.1:1", 0, 5*time.Second).Error(); err != nil {
					t.Fatal(err)
				}
			}
			two, third := g.loseEnd(10, 5)
			for _, s := range two {
				s.start(nil)
				if leads == "after that" && !s.raft.sent.begin(rowsRequest{from: hraft.ServerID(third.id), sent: time.Now()}) {
					t.Fatal("somebody asked for rows already") // the third gets none for now
				}
			}
			g.write(5, two...)
			third.line.cut(false)
			g.same("after the crash")
			members := func(s *testServer) int { return len(s.raft.raft.GetConfiguration().Configuration().Servers) }
			if got := members(third); got != 4 {
				t.Fatalf("%s goes by %d members, so there is nothing to test", third.id, got)
			}
			if leads == "before it finds out" {
				g.transfer(third)
			}
			taken := third.raft.raft.Snapshot()
			if err := taken.Error(); err != nil {
				t.Fatalf("snapshot on %s: %v", third.id, err)
			}
			meta, rows, err := taken.Open()
			if err != nil {
				t.Fatal(err)
			}
			if got := meta.Configuration.Servers; len(got) != 3 {
				t.Errorf("the snapshot of %s has the members %v", third.id, got)
			}
			_ = rows.Close()
			if leads == "after that" {
				g.transfer(third)
				g.leader(two...)
				for _, s := range two {
					s.raft.sent.end(hraft.ServerID(third.id), nil)
				}
			}
			if err := waitUntil(func() error {
				if got := members(third); got != 3 {
					return fmt.Errorf("%s goes by %d members", third.id, got)
				}
				return nil
			}); err != nil {
				t.Error(err)
			}
			g.write(5, g.all...)
			g.same("in the end")
			third.takeSnapshot()
			third.stop()
			third.start(nil)
			if got := members(third); got != 3 {
				t.Errorf("after a start %s goes by %d members", third.id, got)
			}
		})
	}
}

// TestLoneVoterGetsOthers: the only voter of a group crashes. Its log loses more than its store,
// which keeps the writes. Then the group gets another voter, and the first one leaves, as when a
// replica moves to another node.
func TestLoneVoterGetsOthers(t *testing.T) {
	t.Parallel()
	addrs := freeAddrs(t, 2)
	first := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: map[string]string{"n0": addrs["n0"]}}
	second := &testServer{t: t, id: "n1", dir: t.TempDir(), addrs: addrs, joins: true}
	g := &group{t: t, all: []*testServer{first}}
	first.start(nil)
	g.write(10, first)
	dir := t.TempDir()
	first.copyFiles(filesOfLog, dir)
	g.write(10, first)
	first.copyFiles(filesOfStore, dir)
	first.crash(dir)
	first.start(nil)
	defer first.stop()
	second.start(nil)
	defer second.stop()
	g.leader(first)
	least := first.raft.fsm.history.least.Swap(math.MaxUint64) // as if its snapshot lacked some rows
	if err := first.raft.AddVoter("n1", addrs["n1"], 200*time.Millisecond); err == nil || !strings.Contains(err.Error(), "needs a snapshot") {
		t.Errorf("the group gets a voter without all rows: %v", err)
	}
	first.raft.fsm.history.least.Store(least)
	g.write(1, first)
	want := first.contents()
	if err := first.raft.AddVoter("n1", addrs["n1"], 10*time.Second); err != nil {
		t.Fatal(err)
	}
	g.all = append(g.all, second)
	g.same("the new voter")
	if got := second.contents(); !maps.Equal(got, want) {
		t.Errorf("the new voter has %v, want %v", got, want)
	}
	g.transfer(second)
	if err := waitUntil(func() error { return second.raft.RemoveServer("n0", 5*time.Second) }); err != nil {
		t.Fatal(err)
	}
	g.write(1, second)
}

// TestNobodyElseCanLead: a leader goes by the wrong members of the group, and there is no other
// voter. Its rows are right, so it does not wait for those of others, and it does not touch them.
func TestNobodyElseCanLead(t *testing.T) {
	t.Parallel()
	s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1)}
	g := &group{t: t, all: []*testServer{s}}
	s.start(nil)
	defer s.stop()
	g.write(1, s)
	s.raft.fsm.misled.Store(true)
	if err := s.raft.giveUpLead(); !errors.Is(err, errMisled) {
		t.Errorf("it gives up the lead: %v", err)
	}
}

// stopEarlier stops a server, and leaves its files as an earlier version does.
func (s *testServer) stopEarlier() {
	s.t.Helper()
	if err := errors.Join(s.raft.Close(), s.store.Raw().Delete(storage.AppliedKey, pebbledb.Sync), s.log.Raw().Delete(stableKey(logIDKey), pebbledb.Sync),
		s.log.Close(), s.store.Close()); err != nil {
		s.t.Fatal(err)
	}
	s.raft = nil
}

// TestNobodyWritesAfterAnUpgrade: the last thing that happened to a group was that it got a new
// member. Then it gets this version, and nobody writes any more. It must be able to get a voter:
// that needs a snapshot, and Raft takes none before there is a command after the last change of the
// members.
func TestNobodyWritesAfterAnUpgrade(t *testing.T) {
	t.Parallel()
	addrs := freeAddrs(t, 2)
	first := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: map[string]string{"n0": addrs["n0"]}}
	second := &testServer{t: t, id: "n1", dir: t.TempDir(), addrs: addrs, joins: true}
	g := &group{t: t, all: []*testServer{first}}
	first.start(nil)
	g.write(10, first)
	if err := first.raft.raft.AddNonvoter("reader", "127.0.0.1:1", 0, 5*time.Second).Error(); err != nil {
		t.Fatal(err)
	}
	first.stopEarlier()
	first.start(nil)
	defer first.stop()
	second.start(nil)
	defer second.stop()
	g.leader(first)
	if err := first.raft.AddVoter("n1", addrs["n1"], 10*time.Second); err != nil {
		t.Fatal(err)
	}
	g.all = append(g.all, second)
	g.same("the new voter")
}

// TestCrashAfterAnUpgrade: three nodes have so few writes that none has a snapshot. They get this
// version, and then two of them lose the end of their logs.
func TestCrashAfterAnUpgrade(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, false)
	g.write(10, g.all...)
	for _, s := range g.all {
		s.stopEarlier()
	}
	for _, s := range g.all {
		s.start(nil)
	}
	two, third := g.loseEnd(5, 10)
	for _, s := range two {
		s.start(nil)
	}
	g.write(5, two...)
	third.line.cut(false)
	g.same("after the crash")
	g.write(5, g.all...)
	g.same("in the end")
}

// TestLeaderWithAShortLog: the third voter has a snapshot with writes that the two others lost. The first
// entry of their new leader takes the place of one of these. They crash again, and lose that one too: they
// run an earlier version, in which it does not wait for the disk. Now the third leads. For Raft, its log ends
// where the snapshot ends, so it goes on after that. The others need the entries in between.
func TestLeaderWithAShortLog(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, true)
	two, third := g.all[:2], g.all[2]
	crash := func() { // only what waited for the disk is still there: the votes, and the log before them
		t.Helper()
		for _, s := range two {
			s.disk.SetIgnoreSyncs(true)
		}
		for _, s := range two {
			s.stop()
			s.disk.ResetToSyncedState()
			s.disk.SetIgnoreSyncs(false)
		}
	}
	g.write(5, g.all...)
	for _, s := range g.all {
		if err := s.log.Raw().Flush(); err != nil {
			t.Fatal(err)
		}
	}
	g.write(10, g.all...)
	third.takeSnapshot()
	third.line.cut(true)
	crash()
	for _, s := range two {
		s.disk.SetIgnoreSyncs(true)
		s.start(nil)
	}
	leader, end := g.leader(two...), uint64(0)
	third.line.cut(false)
	if err := waitUntil(func() error { // the first entry of a leader comes a moment after its lead begins
		var first hraft.Log
		end = leader.raft.raft.LastIndex()
		last, err1 := newLogStore(third.log.Raw(), nil).LastIndex()
		err2 := newLogStore(leader.log.Raw(), nil).GetLog(end, &first)
		if err := errors.Join(err1, err2); err != nil || last == end && first.Term == leader.raft.Term() {
			return err
		}
		return fmt.Errorf("the log of %s ends with entry %d, and that of %s with entry %d of term %d", third.id, last, leader.id, end, first.Term)
	}); err != nil {
		t.Fatal(err)
	}
	crash()
	two[0].start(nil)
	g.leader(third)
	two[1].start(nil)
	logs := newLogStore(third.log.Raw(), nil)
	last, err1 := logs.LastIndex()
	whole, err2 := logs.hasAll(end, last)
	if err := errors.Join(err1, err2); err != nil || !whole || last < end+9 {
		t.Errorf("the log of %s, which ended with entry %d, goes on up to %d, and has a gap: %v (%v)", third.id, end, last, !whole, err)
	}
	g.write(3, g.all...)
	g.same("after the crash")
	for _, s := range g.all {
		s.stop()
		s.start(nil)
	}
	g.write(3, g.all...)
	g.same("in the end")
}

// send sends a snapshot of the leader to another node, as Raft and DB.sendRows do.
func (s *testServer) send(to *testServer, meta *hraft.SnapshotMeta, raw []byte) error {
	s.t.Helper()
	var resp hraft.InstallSnapshotResponse
	return s.raft.trans.InstallSnapshot(hraft.ServerID(to.id), hraft.ServerAddress(to.addrs[to.id]), &hraft.InstallSnapshotRequest{
		RPCHeader:       hraft.RPCHeader{ProtocolVersion: hraft.ProtocolVersionMax, ID: []byte(s.id), Addr: []byte(s.addrs[s.id])},
		SnapshotVersion: meta.Version, Term: s.raft.Term(), LastLogIndex: meta.Index, LastLogTerm: meta.Term,
		Configuration: hraft.EncodeConfiguration(meta.Configuration), ConfigurationIndex: meta.ConfigurationIndex, Size: meta.Size,
	}, &resp, bytes.NewReader(raw))
}

// TestOldSnapshotOfTheLeader: a snapshot comes so late that the log of this node begins after it. Raft
// would go back to it, and panic because the entries after it are gone.
func TestOldSnapshotOfTheLeader(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 10, false)
	g.write(20, g.all...)
	leader := g.leader(g.all...)
	meta, raw := leader.taken()
	g.write(40, g.all...)
	follower := g.all[slices.IndexFunc(g.all, func(s *testServer) bool { return s != leader })]
	follower.takeSnapshot()
	for range 3 { // so many would take the place of all others
		if err := leader.send(follower, meta, raw); err == nil || !strings.Contains(err.Error(), errNoWayOn.Error()) {
			t.Fatalf("the follower takes it: %v", err)
		}
	}
	if got := follower.lastWrite(); got != g.n {
		t.Errorf("the follower went back to write %d", got)
	}
	g.write(5, g.all...)
	follower.stop()
	follower.start(nil)
	g.write(5, g.all...)
	g.same("in the end")
}

// TestLogBeginsAfterTheSnapshot: all nodes have the same snapshot, and logs that begin after it. That is
// so if the snapshot took long, or came from the leader. Then two of them lose their logs, and go on
// from there with other entries. The third one must be able to do that, too.
func TestLogBeginsAfterTheSnapshot(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, false)
	g.write(10, g.all...)
	leader := g.leader(g.all...)
	meta, raw := leader.taken()
	for _, s := range g.all {
		if s != leader {
			if err := leader.send(s, meta, raw); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, s := range g.all {
		s.stop()
	}
	start := func(s *testServer, lost uint64) {
		t.Helper()
		s.start(func() {
			logs := newLogStore(s.log.Raw(), nil)
			last, err := logs.LastIndex()
			if err == nil {
				err = logs.DeleteRange(1, last)
			}
			for i := range lost {
				b := s.store.Raw().NewBatch()
				err = errors.Join(err, b.Set([]byte(testRows+"lost"), nil, nil),
					logs.StoreLog(&hraft.Log{Index: meta.Index + 1 + i, Term: meta.Term, Type: hraft.LogCommand, Data: bytes.Clone(b.Repr())}), b.Close())
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
	two, third := g.all[:2], g.all[2]
	for _, s := range two {
		start(s, 0)
	}
	g.write(5, two...)
	start(third, 3)
	g.same("nobody writes")
	g.write(5, g.all...)
	g.same("in the end")
	// It needs none. But in the first moment after its start, before Raft has said that the node follows, the node does
	// not answer for the entry before its log. If the leader comes right then, it sends one snapshot, and no more.
	if got := third.raft.fsm.installs.Load(); got > 1 {
		t.Errorf("%s got %d snapshots, but its own is as good as that of the leader", third.id, got)
	}
}

// taken returns a new snapshot of the server.
func (s *testServer) taken() (*hraft.SnapshotMeta, []byte) {
	s.t.Helper()
	taken := s.raft.raft.Snapshot()
	if err := taken.Error(); err != nil {
		s.t.Fatal(err)
	}
	meta, rows, err := taken.Open()
	if err != nil {
		s.t.Fatal(err)
	}
	raw, err := io.ReadAll(rows)
	if err := errors.Join(err, rows.Close()); err != nil {
		s.t.Fatal(err)
	}
	return meta, raw
}

// TestStartWithUselessSnapshots: the snapshots that seem to be the newest do not lead on to the log.
// An earlier version leaves such ones. Raft would panic at each start.
func TestStartWithUselessSnapshots(t *testing.T) {
	t.Parallel()
	s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1), trailing: 5}
	g := &group{t: t, all: []*testServer{s}}
	s.start(nil)
	g.write(30, s)
	s.takeSnapshot()
	g.write(5, s)
	s.stop()
	snaps, err := newSnapshotStore(filepath.Join(s.dir, filesOfSnapshots))
	if err != nil {
		t.Fatal(err)
	}
	_, trans := hraft.NewInmemTransport("")
	for range 2 {
		sink, err := snaps.Create(1, 3, 1000, configurationOf("n0"), 1, trans)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sink.Write(emptySnapshot()); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
	}
	s.start(nil)
	defer s.stop()
	g.same("after the start")
	g.write(5, s)
}
