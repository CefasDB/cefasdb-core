package replication

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// Two voters lost their last entries in a crash, and the third one gave up its own for theirs. But Raft
// on it still remembers some of what was before: a snapshot with writes that are lost, how far the
// group was, or who its members were. These tests let something ordinary happen then.

// losesTerm takes the entries of a term and of later ones from the log, as a crash can.
func (s *testServer) losesTerm(term uint64) {
	s.t.Helper()
	logs := newLogStore(s.log.Raw(), nil)
	last, err := logs.LastIndex()
	first := last + 1
	for entry := (hraft.Log{}); err == nil && first > 1; first-- {
		if err = logs.GetLog(first-1, &entry); err != nil || entry.Term < term {
			break
		}
	}
	if err == nil && first <= last {
		err = logs.DeleteRange(first, last)
	}
	if err != nil {
		s.t.Fatal(err)
	}
}

// endOfLog returns the last entry of the log of a server whose Raft does not run yet.
func (s *testServer) endOfLog() place {
	s.t.Helper()
	logs := newLogStore(s.log.Raw(), nil)
	last, err := logs.LastIndex()
	var entry hraft.Log
	if err == nil && last == 0 {
		err = errors.New("the log is empty")
	}
	if err == nil {
		err = logs.GetLog(last, &entry)
	}
	if err != nil {
		s.t.Fatalf("the end of the log of %s: %v", s.id, err)
	}
	return place{last, entry.Term}
}

// asksFor asks a node to vote for another one, which lacked writes when it started: its log ended with last then. The
// test could go well without the answer: the first to ask is often the right one. And by now the other one can have
// all writes, from this very node if that has won an election in between. So the request says what it had.
func (s *testServer) asksFor(late *testServer, last place) {
	s.t.Helper()
	self := hraft.RPCHeader{ProtocolVersion: hraft.ProtocolVersionMax, ID: []byte(late.id), Addr: []byte(late.addrs[late.id])}
	req := &hraft.RequestVoteRequest{RPCHeader: self, Term: s.raft.Term() + 1, LastLogIndex: last.index, LastLogTerm: last.term, LeadershipTransfer: true}
	var resp hraft.RequestVoteResponse
	if err := late.raft.trans.NetworkTransport.RequestVote(hraft.ServerID(s.id), hraft.ServerAddress(s.addrs[s.id]), req, &resp); err != nil {
		s.t.Fatal(err)
	}
	if resp.Granted {
		s.t.Errorf("%s would vote for %s, which has only the entries up to %v: %s", s.id, late.id, last, s.state())
	}
}

// TestNextLeaderHasAllWrites: the log of the third voter ends before its last snapshot. Raft takes the end
// of that for the last entry of the node, although its writes are lost. So it would vote for a node that
// lacks confirmed writes, or win with the lost ones itself. No disk loses anything any more.
func TestNextLeaderHasAllWrites(t *testing.T) {
	for _, test := range []struct {
		what     string
		trailing uint64
		restarts bool // the third
		loses    bool // the node that was away has nothing of the last term
	}{
		{"one node lags", 0, false, false},
		{"one node lags, and the logs begin later", 60, false, false},
		{"one node lags, and the third starts again", 0, true, false},
		{"one node lacks the last term", 0, false, true},
		{"one node lacks the last term, and the third starts again", 0, true, true},
	} {
		t.Run(test.what, func(t *testing.T) {
			t.Parallel()
			g := startGroup(t, test.trailing, false)
			two, third := g.loseEnd(80, 30)
			for _, s := range two {
				s.start(nil)
			}
			g.write(3, two...)
			leader, late := g.leader(two...), two[0]
			if late == leader {
				late = two[1]
			}
			term := leader.raft.Term()
			late.stop()
			third.line.cut(false)
			g.write(1, leader, third)
			if test.restarts {
				third.stop()
				third.start(nil)
			}
			g.write(5, leader, third)
			leader.stop()
			var had place
			late.start(func() {
				if test.loses {
					late.losesTerm(term)
				}
				had = late.endOfLog()
			})
			third.asksFor(late, had)
			g.leader(late, third)
			leader.start(nil)
			g.same("after the next failure")
			for _, s := range g.all {
				g.transfer(s)
				g.write(1, g.all...)
			}
			g.same("in the end")
		})
	}
}

// getsSnapshot runs a test in which a node that was cut off gets a snapshot of the leader. It runs the test again if that
// returns false because the node needed none: on a busy computer, the leader can send entries that it has read from its log
// just before the snapshot took them away.
func getsSnapshot(t *testing.T, test func() bool) {
	t.Helper()
	for range 5 {
		if test() {
			return
		}
	}
	t.Fatal("the node never needs a snapshot, so there is nothing to test")
}

// TestNextLeaderAfterASnapshot: the log of the third voter is longer than that of the others, but with lost writes.
// So the leader sends its snapshot, and nothing more, because nobody writes. Raft on the third still remembers the
// end of that log. It would take that for the last entry of the node, and vote for one that lacks what only the
// snapshot has. A start would even forget the snapshot. The disks keep all that they have now, but for one node.
func TestNextLeaderAfterASnapshot(t *testing.T) {
	for _, test := range []struct {
		lost     int // how many writes the logs of all others have lost
		restarts bool
	}{{40, false}, {40, true}, {200, false}} {
		t.Run(fmt.Sprintf("%d lost writes, the third starts again: %v", test.lost, test.restarts), func(t *testing.T) {
			t.Parallel()
			getsSnapshot(t, func() bool {
				g := startGroup(t, 5, false)
				g.onlyLog = true
				two, third := g.loseEnd(20, test.lost)
				for _, s := range two {
					s.start(nil)
				}
				g.write(3, two...)
				leader, late := g.leader(two...), two[0]
				if late == leader {
					late = two[1]
				}
				dir := t.TempDir()
				late.copyFiles(filesOfStore, dir)
				late.copyFiles(filesOfLog, dir)
				g.write(12, two...)
				leader.takeSnapshot()
				third.line.cut(false)
				if err := waitUntil(func() error {
					if got := third.lastWrite(); got != g.n {
						return fmt.Errorf("%s has write %d, not %d: %s", third.id, got, g.n, third.state())
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if third.raft.raft.LastIndex() <= leader.raft.raft.LastIndex() || g.leader(two...) != leader {
					return false // Raft on the third remembers no longer log
				}
				late.crash(dir)
				leader.stop()
				if test.restarts {
					third.stop()
					third.start(nil)
				}
				var had place
				late.start(func() { had = late.endOfLog() })
				third.asksFor(late, had)
				g.leader(late, third)
				g.write(0, late, third) // both have the last write
				leader.start(nil)
				g.same("after the next failure")
				for _, s := range g.all {
					g.transfer(s)
					g.write(1, g.all...)
				}
				g.write(test.lost, g.all...) // further than before the crash
				g.same("in the end")
				return true
			})
		})
	}
}

// TestEntriesThatACrashBroughtBack: a leader was cut off, and gave up what only its own log had for the entries of
// the next leader. Then it took a snapshot. An earlier version did not wait until the log was on the disk, too, so a
// crash could bring back the old entries. When the node leads again, a new follower must not get them.
func TestEntriesThatACrashBroughtBack(t *testing.T) {
	t.Parallel()
	g, lost := startGroup(t, 0, false), []byte(testRows+"lost")
	g.write(10, g.all...)
	leader := g.leader(g.all...)
	others := slices.DeleteFunc(slices.Clone(g.all), func(s *testServer) bool { return s == leader })
	last := leader.raft.raft.LastIndex()
	leader.line.cut(true)
	b := leader.store.Raw().NewBatch()
	defer b.Close()
	if err := b.Set(lost, make([]byte, 8), nil); err != nil {
		t.Fatal(err)
	}
	for range 200 { // Raft sends only full requests, of 64 entries, before it finds out that the next ones are not there
		leader.raft.raft.Apply(bytes.Clone(b.Repr()), 0)
	}
	if err := waitUntil(func() error {
		if now := leader.raft.raft.LastIndex(); now < last+200 {
			return fmt.Errorf("the log of %s has %d entries more", leader.id, now-last)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	leader.copyFiles(filesOfLog, dir)
	g.write(250, others...)
	leader.line.cut(false)
	g.write(1, g.all...)
	leader.takeSnapshot()
	leader.copyFiles(filesOfStore, dir)
	leader.crash(dir)
	leader.start(nil)
	g.write(1, g.all...)

	fresh := others[0]
	fresh.stop()
	fresh.dir = t.TempDir()
	g.transfer(leader)
	fresh.gets = func(repr []byte) {
		if bytes.Contains(repr, lost) {
			t.Errorf("%s gets a write that %s had given up", fresh.id, leader.id)
		}
	}
	fresh.start(nil)
	g.same("a new disk")
	g.write(5, g.all...)
	g.same("in the end")
}

// TestQuietGroupAfterASnapshot: the log of the third voter is shorter than what Raft has passed on there.
// The node is away for a moment, and then gets a snapshot of the leader. Raft passes on what comes
// after that only once the group is further than before the crash. If the clients stop, the node
// would answer with old rows for ever.
func TestQuietGroupAfterASnapshot(t *testing.T) {
	t.Parallel()
	getsSnapshot(t, func() bool {
		g := startGroup(t, 5, false)
		g.onlyLog = true
		two, third := g.loseEnd(20, 60)
		for _, s := range two {
			s.start(nil)
		}
		g.write(1, two...)
		third.line.cut(false)
		g.same("after the crash")

		third.line.cut(true)
		g.write(10, two...)
		g.leader(two...).takeSnapshot()
		third.line.cut(false)
		if err := waitUntil(func() error {
			if third.raft.fsm.installs.Load() == 0 && third.lastWrite() != g.n {
				return errors.New("no snapshot yet")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if third.raft.fsm.installs.Load() == 0 {
			return false
		}
		g.write(5, two...)
		if was, is := third.raft.raft.CommitIndex(), two[0].raft.raft.LastIndex(); was <= is {
			t.Fatalf("the group is at entry %d, and was at %d: there is nothing to test", is, was)
		}
		g.same("nobody writes")
		g.write(80, g.all...) // further than before the crash
		g.same("in the end")
		return true
	})
}

// TestKilledWhileItLoads: the third voter must begin again with a snapshot of the leader, and is killed whenever it loads
// that, for instance because it needs too much memory. Each time the leader sends it once more, because it takes long to
// write a later one. The library keeps no more than three, so in the end the one that leads to the log of the node is gone,
// and Raft panics at each start.
func TestKilledWhileItLoads(t *testing.T) {
	t.Parallel()
	getsSnapshot(t, func() bool {
		g := startGroup(t, 5, false)
		two, third := g.loseEnd(20, 60)
		sending := rowsRequest{from: hraft.ServerID(third.id), sent: time.Now()}
		for _, s := range two {
			s.start(nil)
			if !s.raft.sent.begin(sending) {
				t.Fatal("somebody asked for rows already")
			}
		}
		g.write(5, two...)
		g.leader(two...).takeSnapshot()
		third.stop()
		snapshots := func() []*hraft.SnapshotMeta {
			snaps, err := newSnapshotStore(filepath.Join(third.dir, filesOfSnapshots))
			if err != nil {
				t.Fatal(err)
			}
			all, err := snaps.List()
			if err != nil {
				t.Fatal(err)
			}
			return all
		}
		own := snapshots()[0].Term
		for slices.ContainsFunc(snapshots(), func(s *hraft.SnapshotMeta) bool { return s.Term == own }) {
			var running atomic.Pointer[fsm]
			var once sync.Once
			loads := make(chan string, 1)
			third.midway = func() {
				if f := running.Load(); f != nil && f.installs.Load() > 0 {
					once.Do(func() {
						dir := t.TempDir()
						third.copyFiles(filesOfStore, dir)
						third.copyFiles(filesOfLog, dir)
						loads <- dir
					})
				}
			}
			third.start(nil)
			running.Store(third.raft.fsm)
			if err := waitUntil(func() error {
				if len(loads) == 0 && third.lastWrite() != g.n {
					return errors.New("it gets nothing")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(loads) == 0 {
				return false
			}
			third.crash(<-loads)
		}
		third.midway = nil
		third.start(nil)
		g.same("after the start")
		for _, s := range two {
			s.raft.sent.end(sending.from, nil)
		}
		for _, s := range g.all {
			g.transfer(s)
			g.write(1, g.all...)
		}
		g.write(60, g.all...) // further than before the crash
		g.same("in the end")
		return true
	})
}

// TestMembersAfterACrash: the third voter leads, and its log is shorter than what Raft has passed on there.
// A change of the members needs an entry that Raft believes to have passed on already, so nobody
// would ever get an answer.
func TestMembersAfterACrash(t *testing.T) {
	for _, joins := range []bool{false, true} {
		t.Run(fmt.Sprintf("a voter joins: %v", joins), func(t *testing.T) {
			t.Parallel()
			g := startGroup(t, 0, false)
			g.onlyLog = true
			two, third := g.loseEnd(20, 30)
			for _, s := range two {
				s.start(nil)
			}
			g.write(1, two...)
			third.line.cut(false)
			g.same("after the crash")
			want := 2
			change := func() error { return third.raft.RemoveServer(two[1].id, 5*time.Second) }
			if joins {
				want = 4
				change = func() error { return third.raft.AddVoter("n9", "127.0.0.1:1", 5*time.Second) }
			}
			if err := waitUntil(func() error {
				g.transfer(third)
				done := make(chan error, 1)
				go func() { done <- change() }()
				select {
				case err := <-done:
					return err
				case <-time.After(20 * time.Second):
					t.Fatalf("no answer; %s", third.state())
					return nil
				}
			}); err != nil {
				t.Fatal(err)
			}
			if got := third.raft.raft.GetConfiguration().Configuration().Servers; len(got) != want {
				t.Errorf("the group has the members %v, want %d", got, want)
			}
		})
	}
}

// TestFirstCommandsOfANode: only the first command after a start takes the mark of the store away, however
// it comes: see takesMark.
func TestFirstCommandsOfANode(t *testing.T) {
	t.Parallel()
	s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1)}
	inTerm := func() error { return s.raft.ReplicateInTerm(s.oneWrite("one", 1), s.raft.Term()) }
	merged := func() error { return s.raft.Replicate(s.oneWrite("one", 2)) }
	var want []bool
	for _, writes := range [][]func() error{{inTerm, inTerm, merged}, {merged, merged, inTerm}} {
		s.start(nil)
		(&group{t: t, all: []*testServer{s}}).leader(s)
		for i, write := range writes {
			if err := write(); err != nil {
				t.Fatal(err)
			}
			want = append(want, i == 0)
		}
		if m, err := readMark(s.store.Raw()); err != nil || m.index != s.raft.raft.LastIndex() {
			t.Errorf("the store has the mark %+v (%v) after entry %d", m, err, s.raft.raft.LastIndex())
		}
		if len(want) < 6 {
			s.stop()
		}
	}
	logs := newLogStore(s.log.Raw(), nil)
	last, err := logs.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	var got []bool
	for i := uint64(1); i <= last; i++ {
		var entry hraft.Log
		if err := logs.GetLog(i, &entry); err != nil {
			t.Fatal(err)
		}
		if !forStore(&entry) {
			continue
		}
		repr, err := decodeRaftPayload(entry.Data)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, deletesMark(t, repr))
	}
	if !slices.Equal(got, want) {
		t.Errorf("the commands take the mark: %v, want %v", got, want)
	}
}

// missesChange lets the third voter lead, and Raft there does not notice that the last change of the members is
// certain. A crash took the last writes from the two others. In the place of these a node has joined the group, and
// left it again. The third voter had passed on that many entries before.
func (g *group) missesChange() (third *testServer) {
	g.t.Helper()
	g.onlyLog = true
	two, third := g.loseEnd(20, 30)
	for _, s := range two {
		s.start(nil)
	}
	g.write(1, two...)
	third.line.cut(false)
	g.same("after the crash")
	if err := waitUntil(func() error { return g.leader(two...).raft.AddVoter("n9", "127.0.0.1:1", 5*time.Second) }); err != nil {
		g.t.Fatal(err)
	}
	if err := waitUntil(func() error { return g.leader(two...).raft.RemoveServer("n9", 5*time.Second) }); err != nil {
		g.t.Fatal(err)
	}
	g.write(1, g.all...)
	g.transfer(third)
	return third
}

// TestSnapshotKnowsTheMembers: a leader has missed that a node has left the group. Its snapshot must not bring
// that node back.
func TestSnapshotKnowsTheMembers(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 5, false)
	third := g.missesChange()
	for range 2 { // the log has the change only for the first
		g.write(40, g.all...)
		third.takeSnapshot()
	}
	if third.raft.fsm.misled.Load() {
		t.Errorf("%s believes that it goes by a change that is lost", third.id)
	}
	third.stop()
	third.start(nil)
	if got := third.raft.raft.GetConfiguration().Configuration().Servers; len(got) != 3 {
		t.Errorf("after a start the group has the members %v", got)
	}
	g.same("in the end")
}

// TestNextChangeOfTheMembers: Raft takes a change of the members only once the last one is certain. A leader that
// has missed that must make room for another one.
func TestNextChangeOfTheMembers(t *testing.T) {
	for _, inLog := range []bool{true, false} {
		t.Run(fmt.Sprintf("the log still has the last change: %v", inLog), func(t *testing.T) {
			t.Parallel()
			g := startGroup(t, 5, false)
			third := g.missesChange()
			if !inLog {
				g.write(40, g.all...)
				third.takeSnapshot()
			}
			if err := third.raft.AddVoter("n9", "127.0.0.1:1", time.Second); !errors.Is(err, ErrNotLeader) || third.raft.IsLeader() {
				t.Fatalf("a change that Raft cannot take: %v; %s", err, third.state())
			}
			if err := waitUntil(func() error { return g.leader(g.all...).raft.AddVoter("n9", "127.0.0.1:1", 5*time.Second) }); err != nil {
				t.Fatal(err)
			}
			g.write(1, g.all...)
			g.transfer(third)
			if err := waitUntil(func() error { return third.raft.RemoveServer("n9", 5*time.Second) }); err != nil {
				t.Fatalf("%s knows now what is certain, and still takes no change: %v", third.id, err)
			}
			g.write(1, g.all...)
			for _, s := range g.all {
				if got := s.raft.raft.GetConfiguration().Configuration().Servers; len(got) != 3 {
					t.Errorf("%s goes by the members %v", s.id, got)
				}
			}
		})
	}
}

// TestChangeWaitsForTheTerm: a leader must confirm an entry of its own term before it changes the members of the group.
// Otherwise the last leader can have another change under way, and in the end there are two majorities that have no
// node in common. Raft looks at how far the group is. But the third voter still knows how far it was before the crash.
func TestChangeWaitsForTheTerm(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, false)
	g.onlyLog = true
	two, third := g.loseEnd(20, 30)
	for _, s := range two {
		s.start(nil)
	}
	g.write(1, two...)
	third.line.cut(false)
	g.same("after the crash")
	goOn := make(chan struct{})
	release := sync.OnceFunc(func() { close(goOn) })
	time.AfterFunc(20*time.Second, release) // so that nothing waits for ever if one of them has something to write
	for _, s := range two {                 // from now on they only answer heartbeats, and vote
		waits := make(chan struct{})
		go func() {
			_ = s.raft.fsm.history.logs.locked(func() error {
				close(waits)
				<-goOn
				return nil
			})
		}()
		<-waits
	}
	g.transfer(third)
	changed := make(chan error, 1)
	go func() { changed <- third.raft.AddVoter("n9", "127.0.0.1:1", 300*time.Millisecond) }()
	var err error
	select {
	case err = <-changed:
	case <-time.After(2 * time.Second):
	}
	change, err2 := third.raft.fsm.history.lastChange(1, math.MaxUint64)
	if err == nil || err2 != nil || change != nil {
		t.Errorf("AddVoter: %v; the log has the change %+v (%v) before anybody has confirmed that %s leads: %s", err, change, err2, third.id, third.state())
	}
	release()
	if err := waitUntil(func() error { return g.leader(g.all...).raft.AddVoter("n9", "127.0.0.1:1", 5*time.Second) }); err != nil {
		t.Fatal(err)
	}
	if err := waitUntil(func() error { return g.leader(g.all...).raft.RemoveServer("n9", 5*time.Second) }); err != nil {
		t.Fatal(err)
	}
	g.write(1, g.all...)
	g.same("in the end")
}

// TestNobodyKnowsTheMembers: the third voter leads, and goes by a change of the members that a crash took from
// the others. Neither its log nor a snapshot says any more who they were before that. The others need its
// rows, so none of them can lead, and they get no snapshot before it says who the members are. Then
// all of them get the change again. But while one is silent, that could know more.
func TestNobodyKnowsTheMembers(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, false)
	g.onlyLog = true
	var change uint64
	g.losesToo = func(leader *testServer) {
		joins := leader.raft.raft.AddNonvoter("reader", "127.0.0.1:1", 0, 5*time.Second)
		if err := joins.Error(); err != nil {
			t.Fatal(err)
		}
		change = joins.Index()
	}
	two, third := g.loseEnd(10, 5)
	for _, s := range two {
		s.start(nil)
	}
	g.write(5, two...)
	third.line.cut(false)
	g.same("after the crash")
	g.transfer(third)
	if err := newLogStore(third.log.Raw(), nil).DeleteRange(1, change-1); err != nil {
		t.Fatal(err)
	}
	two[1].line.cut(true)
	for _, s := range two {
		s.raft.LosesRowsForTest()
	}
	if err := waitUntil(func() error {
		if !third.raft.fsm.misled.Load() {
			return fmt.Errorf("%s does not find out that it goes by the wrong members", third.id)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for until := time.Now().Add(3 * time.Second); time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
		if !third.raft.fsm.misled.Load() {
			t.Fatalf("%s has repeated the change, but %s is silent", third.id, two[1].id)
		}
	}
	two[1].line.cut(false)
	installs := third.raft.fsm.installs.Load()
	g.same("nobody writes")
	if err := waitUntil(func() error {
		for _, s := range g.all {
			if got := s.raft.raft.GetConfiguration().Configuration().Servers; len(got) != 4 || s.raft.fsm.misled.Load() {
				return fmt.Errorf("%s goes by the members %v, and believes that they are wrong: %v", s.id, got, s.raft.fsm.misled.Load())
			}
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
	if got := third.raft.fsm.installs.Load(); got != installs {
		t.Errorf("%s got a snapshot, although it had repeated the change itself", third.id)
	}
	g.write(5, g.all...)
	g.same("in the end")
}

// TestOnlyAMisledVoterHasTheRows: the stores of two voters lack rows. The third has them, but it goes by a change
// of the members that a crash took from the others, so it asks for a snapshot, too. A leader without
// rows must not take that for a third store without them, and keep what it has.
func TestOnlyAMisledVoterHasTheRows(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, false)
	g.losesToo = func(leader *testServer) {
		if err := leader.raft.raft.AddNonvoter("reader", "127.0.0.1:1", 0, 5*time.Second).Error(); err != nil {
			t.Fatal(err)
		}
	}
	two, third := g.loseEnd(10, 5)
	var keeps atomic.Bool
	for _, s := range two {
		s.start(nil)
		if !s.raft.sent.begin(rowsRequest{from: hraft.ServerID(third.id), sent: time.Now()}) {
			t.Fatal("somebody asked for rows already") // the third gets no snapshot for now
		}
		s.raft.fsm.mu.Lock()
		s.raft.fsm.out = lineWriter(func(line string) {
			keeps.Store(keeps.Load() || strings.Contains(line, "no voter has better rows"))
			_, _ = said{s}.Write([]byte(line))
		})
		s.raft.fsm.mu.Unlock()
	}
	g.write(5, two...)
	third.line.cut(false)
	g.same("after the crash")
	if err := third.raft.raft.Snapshot().Error(); err != nil || !third.raft.fsm.misled.Load() {
		t.Fatalf("a snapshot of %s: %v; it knows that it goes by the wrong members: %v", third.id, err, third.raft.fsm.misled.Load())
	}
	leader := g.leader(two...)
	other := two[0]
	if other == leader {
		other = two[1]
	}
	if !leader.raft.sent.begin(rowsRequest{from: hraft.ServerID(other.id), sent: time.Now()}) {
		t.Fatal("somebody asked for rows already") // it gets none before the leader has lost its own: see TestLeaderWithAPartOfTheRows
	}
	other.raft.LosesRowsForTest()
	if err := waitUntil(func() error {
		for from, want := range map[*testServer]need{other: needRows, third: needMembers} {
			if said := leader.raft.trans.lastHeard(hraft.ServerID(from.id)); said.term != leader.raft.Term() || said.needs != want {
				return fmt.Errorf("%s has said %+v in term %d, want the need %d", from.id, said, leader.raft.Term(), want)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	leader.raft.LosesRowsForTest()
	leader.raft.sent.end(hraft.ServerID(other.id), errNoNeed)
	g.same("nobody writes")
	for _, s := range two {
		s.raft.sent.end(hraft.ServerID(third.id), nil)
	}
	if err := waitUntil(func() error {
		if got := third.raft.raft.GetConfiguration().Configuration().Servers; len(got) != 3 || third.raft.fsm.misled.Load() {
			return fmt.Errorf("%s goes by the members %v", third.id, got)
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
	g.write(5, g.all...)
	g.same("in the end")
	if keeps.Load() {
		t.Error("a leader without rows kept what it had")
	}
}

// TestBarrierWithoutTheLead: if a store is in doubt, the leader takes the next entry of its own for certain. So a node must not
// take note of a lead that it does not have.
func TestBarrierWithoutTheLead(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, false)
	g.write(3, g.all...)
	leader := g.leader(g.all...)
	follower := g.all[slices.IndexFunc(g.all, func(s *testServer) bool { return s != leader })]
	if !leader.raft.sent.begin(rowsRequest{from: hraft.ServerID(follower.id), sent: time.Now()}) { // so it does not get any
		t.Fatal("somebody has asked for rows already")
	}
	follower.raft.LosesRowsForTest()
	led := func() place {
		follower.raft.fsm.mu.Lock()
		defer follower.raft.fsm.mu.Unlock()
		return follower.raft.fsm.led
	}
	before := led()
	if err := follower.raft.Barrier(5 * time.Second); !errors.Is(err, ErrNotLeader) {
		t.Errorf("a barrier on a follower: %v", err)
	}
	if after := led(); after != before || follower.raft.IsLeader() {
		t.Errorf("the follower thinks that it leads since entry %v, and before %v", after, before)
	}
	leader.raft.sent.end(hraft.ServerID(follower.id), nil)
	g.write(1, g.all...)
	g.same("in the end")
}

// TestAfterTheLead: one node is down for long, and the log of the leader begins after what that has. So the leader tries to
// send its snapshot, again and again, with longer and longer pauses. Then another node gets the lead, and nobody writes.
// After its last pause, Raft on the former leader still looks for the entry before the next one. That it is not there is no
// reason to ask the new leader for a snapshot.
func TestAfterTheLead(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 5, false)
	g.write(10, g.all...)
	former := g.leader(g.all...)
	others := slices.DeleteFunc(slices.Clone(g.all), func(s *testServer) bool { return s == former })
	next, away := others[0], others[1]
	away.stop()
	since := time.Now()
	g.write(20, former, next)
	former.takeSnapshot()
	first, err := newLogStore(former.log.Raw(), nil).FirstIndex()
	if err != nil || first < 20 {
		t.Fatalf("the log begins with entry %d (%v): there is nothing to test", first, err)
	}
	time.Sleep(2 * time.Second) // so that the pause is much longer than the change of the leader takes
	g.transfer(next)
	gets := func() bool {
		next.raft.sent.mu.Lock()
		defer next.raft.sent.mu.Unlock()
		_, gets := next.raft.sent.to[hraft.ServerID(former.id)]
		return gets
	}
	for until := time.Now().Add(time.Since(since) + time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) { // no pause is longer
		if gets() { // it has asked for it twice in a row
			t.Fatalf("%s sends the former leader a snapshot", next.id)
		}
	}
	if heard := next.raft.trans.lastHeard(hraft.ServerID(former.id)); heard.needs != noNeed {
		t.Errorf("the former leader still tells %s that it needs a snapshot: %+v", next.id, heard)
	}
	away.start(nil)
	g.write(1, g.all...)
	g.same("in the end")
}
