package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// waitingApplier does not go on before the gate is open.
type waitingApplier struct {
	CommittedBatchApplier
	waits, gate chan struct{}
}

func (a waitingApplier) ApplyCommittedBatch(repr, applied []byte) error {
	select {
	case a.waits <- struct{}{}:
	default:
	}
	<-a.gate
	return a.CommittedBatchApplier.ApplyCommittedBatch(repr, applied)
}

// oneWrite returns a batch.
func (s *testServer) oneWrite(key string, n uint64) []byte {
	s.t.Helper()
	b := s.store.Batch()
	defer b.Close()
	if err := b.Set([]byte("cefas/other/"+key), binary.BigEndian.AppendUint64(nil, n), nil); err != nil {
		s.t.Fatal(err)
	}
	return bytes.Clone(b.Repr())
}

// TestCloseAnswersAll: a node closes while entries wait for the state machine. When Raft stops, it leaves
// some of them without an answer. Whoever waits for one would do so for ever, and Close too. After the
// answer nobody may use the batch of the caller any more, who can write the next one into the same memory.
func TestCloseAnswersAll(t *testing.T) {
	for _, test := range []struct {
		who    string
		window int
		ask    func(d *DB, repr []byte) error
	}{
		{"writes", 1, (*DB).Replicate},
		{"writes, with several entries on their way", MaxApplyWindow, (*DB).Replicate},
		{"writes in a term", 1, func(d *DB, repr []byte) error { return d.ReplicateInTerm(repr, d.Term()) }},
		{"strong reads", 1, func(d *DB, _ []byte) error { return d.Barrier(10 * time.Second) }},
		{"the loop that wants a snapshot", 1, func(d *DB, _ []byte) error {
			d.fsm.history.least.Store(math.MaxUint64)
			select {
			case d.settled <- struct{}{}:
			default:
			}
			return nil
		}},
	} {
		t.Run(test.who, func(t *testing.T) {
			t.Parallel()
			for range 4 {
				s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1), window: test.window}
				s.start(nil)
				g := &group{t: t, all: []*testServer{s}}
				g.write(1, s)
				d, waits, gate := s.raft, make(chan struct{}, 1), make(chan struct{})
				d.fsm.mu.Lock()
				d.fsm.applier = waitingApplier{d.fsm.applier, waits, gate}
				d.fsm.mu.Unlock()
				first := d.raft.Apply(s.oneWrite("first", 1), 0)
				<-waits // the state machine works on it, and the others wait
				var asked sync.WaitGroup
				for n := range uint64(8) {
					repr := s.oneWrite("one", n)
					asked.Go(func() {
						_ = test.ask(d, repr)
						clear(repr)
					})
				}
				if err := waitUntil(func() error {
					if d.raft.AppliedIndex() <= first.Index() {
						return errors.New("Raft has passed on nothing yet")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				time.Sleep(20 * time.Millisecond) // for the rest of them
				closed, answered := make(chan error, 1), make(chan struct{})
				go func() { closed <- d.Close() }()
				go func() {
					asked.Wait()
					close(answered)
				}()
				time.Sleep(20 * time.Millisecond)
				close(gate)
				late := time.After(20 * time.Second)
				select {
				case err := <-closed:
					if err != nil {
						t.Error(err)
					}
				case <-late:
					t.Fatal("Close never ends")
				}
				select {
				case <-answered:
				case <-late:
					t.Fatal("somebody never gets an answer")
				}
				if err := errors.Join(s.log.Close(), s.store.Close()); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// TestCloseWaitsForTheMerge: a batch belongs to its caller again as soon as the write has ended. So no write may end while
// the loop makes an entry of it, and the loop may use none after that.
func TestCloseWaitsForTheMerge(t *testing.T) {
	t.Parallel()
	s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1)}
	s.start(nil)
	(&group{t: t, all: []*testServer{s}}).write(1, s)
	d, written, closed := s.raft, make(chan error, 2), make(chan error, 1)
	d.merging.Lock() // as the loop has it
	for range cap(written) {
		repr := s.oneWrite("one", 1)
		go func() { written <- d.Replicate(repr) }()
	}
	if err := waitUntil(func() error {
		if len(d.applyCh) != 1 {
			return errors.New("the loop has none of the writes")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	go func() { closed <- d.Close() }()
	time.Sleep(300 * time.Millisecond)
	if len(written) > 0 || len(closed) > 0 {
		t.Errorf("%d writes have ended too early, and Close %d times", len(written), len(closed))
	}
	d.merging.Unlock()
	if err := <-closed; err != nil {
		t.Error(err)
	}
	for range cap(written) {
		if err := <-written; err == nil {
			t.Error("the group has not got a write, and yet it is certain")
		}
	}
	late := &applyReq{repr: []byte("no batch"), done: make(chan error, 1)}
	if _, ok := d.submit(late); ok || len(late.done) > 0 {
		t.Error("the loop looks at a request after the end")
	}
	s.stop()
}

// TestCloseWhileManyWrite: every write ends, and then its batch belongs to the caller again. Only the race
// detector notices if somebody still reads it.
func TestCloseWhileManyWrite(t *testing.T) {
	t.Parallel()
	for round := range 20 {
		s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1), window: 1 + round%2*(MaxApplyWindow-1)}
		s.start(nil)
		(&group{t: t, all: []*testServer{s}}).write(1, s)
		var writers sync.WaitGroup
		var written atomic.Int64
		d := s.raft
		for id := range 200 {
			repr := s.oneWrite(fmt.Sprint("of-", id), 1)
			own := bytes.Clone(repr)
			writers.Go(func() {
				for {
					err := d.Replicate(repr)
					clear(repr)
					if err != nil {
						return
					}
					written.Add(1)
					copy(repr, own)
				}
			})
		}
		if err := waitUntil(func() error {
			if written.Load() < int64(1000+100*round) {
				return errors.New("they do not write")
			}
			return nil
		}); err != nil {
			t.Error(err)
		}
		s.stop()
		ended := make(chan struct{})
		go func() {
			writers.Wait()
			close(ended)
		}()
		select {
		case <-ended:
		case <-time.After(20 * time.Second):
			t.Fatal("a write never ends")
		}
	}
}

// TestCloseWhileAVoterWaits: the group cannot get a voter before this leader has a snapshot for it. While somebody waits for
// that, the node closes, and its stores right after it. Nobody may look into them any more.
func TestCloseWhileAVoterWaits(t *testing.T) {
	t.Parallel()
	for range 5 {
		s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1)}
		s.start(nil)
		(&group{t: t, all: []*testServer{s}}).write(1, s)
		d := s.raft
		d.fsm.history.least.Store(math.MaxUint64)
		var waits sync.WaitGroup
		for range 20 {
			waits.Go(func() {
				if err := d.AddVoter("n1", "127.0.0.1:1", 20*time.Second); err == nil {
					t.Error("the group has a voter that does not get all rows")
				}
			})
			time.Sleep(time.Millisecond)
		}
		s.stop()
		waits.Wait()
		if d.missedChange() {
			t.Error("a node that has closed gives the lead away")
		}
	}
}

// TestCloseWaitsForAReader: the stores are closed right after the node.
func TestCloseWaitsForAReader(t *testing.T) {
	t.Parallel()
	s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1)}
	s.start(nil)
	d, reads, gate := s.raft, make(chan struct{}), make(chan struct{})
	read, closed := make(chan error, 1), make(chan struct{})
	go func() {
		read <- d.whileOpen(func() error {
			close(reads)
			<-gate
			return nil
		})
	}()
	<-reads
	go func() {
		defer close(closed)
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-closed:
		t.Error("Close does not wait")
	case <-time.After(300 * time.Millisecond):
	}
	close(gate)
	if err := <-read; err != nil {
		t.Error(err)
	}
	<-closed
	s.stop()
	if err := d.whileOpen(func() error { return errors.New("it reads") }); !errors.Is(err, errClosing) {
		t.Errorf("after Close: %v", err)
	}
}

// TestCloseWhileTheOthersHang: the disks of the others hang, so the group confirms nothing. But they still
// answer heartbeats, so the leader goes on to lead for as long as that lasts. It must be able to stop.
func TestCloseWhileTheOthersHang(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, false)
	g.write(3, g.all...)
	leader := g.leader(g.all...)
	gate := make(chan struct{})
	open := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(open)
	for _, s := range g.all {
		if s == leader {
			continue
		}
		hangs := make(chan struct{})
		go func() {
			_ = s.raft.fsm.history.logs.locked(func() error {
				close(hangs)
				<-gate
				return nil
			})
		}()
		<-hangs
	}
	answered := make(chan error, 2)
	last := leader.raft.raft.LastIndex()
	go func() { answered <- leader.raft.Replicate(leader.oneWrite("one", 1)) }()
	go func() { answered <- leader.raft.Barrier(10 * time.Second) }()
	if err := waitUntil(func() error {
		if leader.raft.raft.LastIndex() < last+2 {
			return errors.New("nobody asks yet")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond) // longer than a leader goes on without the others
	if len(answered) > 0 || !leader.raft.IsLeader() {
		t.Fatalf("there is nothing to test: %s", leader.state())
	}
	closed := make(chan error, 1)
	go func() { closed <- leader.raft.Close() }()
	late := time.After(20 * time.Second)
	for range cap(answered) {
		select {
		case err := <-answered:
			if err == nil {
				t.Error("nobody has confirmed the entry, and yet it is certain")
			}
		case <-late:
			t.Fatal("somebody never gets an answer")
		}
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Error(err)
		}
	case <-late:
		t.Fatal("Close never ends")
	}
	leader.stop()
	open()
	leader.start(nil)
	g.write(3, g.all...)
	g.same("in the end")
}

// TestCloseWhileItHandsOverTheLead: Raft can stop before it has seen the request for that. Then it never answers it.
func TestCloseWhileItHandsOverTheLead(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, false)
	for range 6 { // Raft takes one of the two at random
		g.write(1, g.all...)
		leader := g.leader(g.all...)
		d, to := leader.raft, g.all[0]
		if to == leader {
			to = g.all[1]
		}
		if err := waitUntil(func() error { return d.CanLead(to.id) }); err != nil {
			t.Fatal(err)
		}
		hangs, gate := make(chan struct{}), make(chan struct{})
		go func() {
			_ = d.fsm.history.logs.locked(func() error {
				close(hangs)
				<-gate
				return nil
			})
		}()
		<-hangs
		d.raft.Apply(leader.oneWrite("one", 1), 0) // Raft waits for its log
		gave, closed := make(chan error, 1), make(chan error, 1)
		go func() { gave <- d.TransferLeadership(to.id, to.addrs[to.id], time.Minute) }()
		time.Sleep(20 * time.Millisecond)
		go func() { closed <- d.Close() }()
		time.Sleep(20 * time.Millisecond)
		close(gate)
		late := time.After(20 * time.Second)
		select {
		case <-gave:
		case <-late:
			t.Fatal("the transfer never ends")
		}
		select {
		case err := <-closed:
			if err != nil {
				t.Error(err)
			}
		case <-late:
			t.Fatal("Close never ends")
		}
		leader.stop()
		leader.start(nil)
	}
	g.write(3, g.all...)
	g.same("in the end")
}

// TestLeaderLeavesTheGroup: a leader takes itself out of the group while clients write. Raft would stop
// itself then, with writes that never get an answer. Here it goes on as a follower, until it is closed.
func TestLeaderLeavesTheGroup(t *testing.T) {
	t.Parallel()
	g := startGroup(t, 0, false)
	g.write(3, g.all...)
	leader := g.leader(g.all...)
	var clients sync.WaitGroup
	for client := range 8 {
		clients.Go(func() {
			for n := uint64(0); leader.raft.Replicate(leader.oneWrite(fmt.Sprint(client), n)) == nil; n++ {
			}
		})
	}
	time.Sleep(50 * time.Millisecond)
	if err := leader.raft.RemoveServer(leader.id, 10*time.Second); err != nil {
		t.Error(err)
	}
	answered := make(chan struct{})
	go func() {
		clients.Wait()
		close(answered)
	}()
	select {
	case <-answered:
	case <-time.After(20 * time.Second):
		t.Fatal("a write never gets an answer")
	}
	rest := slices.DeleteFunc(slices.Clone(g.all), func(s *testServer) bool { return s == leader })
	g.write(3, rest...)
	if err := waitUntil(func() error {
		if !leader.raft.Removed() {
			return fmt.Errorf("%s does not know that it is no member any more", leader.id)
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
	if state := leader.raft.raft.State(); state != hraft.Follower {
		t.Errorf("Raft on %s is a %v", leader.id, state)
	}
	leader.stop()
	g.write(3, rest...)
}

// TestLogAfterTheShutdown: with each lead, Raft starts a goroutine that looks at the oldest entry of the log every
// ten seconds, and its shutdown does not wait for that one. So the log can be asked when its store is closed. It
// must answer with an error then: Pebble panics.
func TestLogAfterTheShutdown(t *testing.T) {
	t.Parallel()
	s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1)}
	s.start(nil)
	if err := waitUntil(func() error { return s.write(1) }); err != nil {
		t.Fatal(err)
	}
	d := s.raft
	asked := raftLogs{d.logs, d.fsm, d.is} // what Raft has
	s.stop()
	if first, err := asked.FirstIndex(); !errors.Is(err, errLogClosed) {
		t.Errorf("the first entry of a closed log is %d, error %v", first, err)
	}
	var entry hraft.Log
	if err := asked.GetLog(1, &entry); !errors.Is(err, errLogClosed) {
		t.Errorf("entry 1 of a closed log: error %v", err)
	}
}
