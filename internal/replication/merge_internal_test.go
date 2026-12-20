package replication

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strconv"
	"testing"

	"github.com/cockroachdb/pebble"
)

func applyRequest(repr []byte) *applyReq {
	return &applyReq{repr: repr, done: make(chan error, 1)}
}

func TestDrainApplyRequestsBoundAndOrder(t *testing.T) {
	t.Parallel()
	queue := make(chan *applyReq, raftMergeBatch+2)
	want := make([]*applyReq, cap(queue))
	for i := range want {
		want[i] = applyRequest(nil)
		queue <- want[i]
	}
	for _, n := range []int{raftMergeBatch, 2} {
		got := drainApplyRequests(<-queue, queue)
		if len(got) != n {
			t.Fatalf("got %d requests, want %d", len(got), n)
		}
		for i, r := range got {
			if r != want[i] {
				t.Fatalf("out of order at %d", i)
			}
		}
		want = want[n:]
	}
}

func appendTestBatch(t *testing.T, db *pebble.DB, want *pebble.Batch, i int) []byte {
	t.Helper()
	part := db.NewBatch()
	defer func() { _ = part.Close() }()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	key := []byte(fmt.Sprintf("k/%02d", i%5))
	check(part.Set(key, bytes.Repeat([]byte{byte(i & 0x7f)}, 4096), nil))
	check(part.LogData([]byte("log only"), nil))
	check(part.Delete([]byte("k/01"), nil))
	check(part.Merge([]byte("k/02"), []byte("m"), nil))
	check(part.DeleteRange([]byte("a"), []byte("c"), nil))
	check(part.RangeKeySet([]byte("d"), []byte("f"), nil, []byte("v"), nil))
	check(want.Apply(part, nil))
	return bytes.Clone(part.Repr())
}

func TestMergeApplyRequestsMatchesPebble(t *testing.T) {
	t.Parallel()
	db := openMemPebble(t)
	for _, n := range []int{1, 2, 8, raftMergeBatch} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			t.Parallel()
			checkMergedBatch(t, db, n)
		})
	}
}

func checkMergedBatch(t *testing.T, db *pebble.DB, n int) {
	t.Helper()
	want := db.NewBatch()
	defer func() { _ = want.Close() }()
	reqs := make([]*applyReq, n)
	inputs := make([][]byte, n)
	for i := range n {
		reqs[i] = applyRequest(appendTestBatch(t, db, want, i))
		inputs[i] = bytes.Clone(reqs[i].repr)
	}
	got, valid := mergeApplyRequests(reqs)
	if len(valid) != n || !bytes.Equal(got, want.Repr()) {
		t.Fatal("merged representation differs from Pebble")
	}
	for i, r := range valid {
		if len(r.done) != 0 || !bytes.Equal(r.repr, inputs[i]) {
			t.Fatalf("early reply, mutation or reorder at %d", i)
		}
		clear(r.repr)
	}
	if !bytes.Equal(got, want.Repr()) {
		t.Fatal("proposal aliases writer memory")
	}
}

func TestMergeApplyRequestsRejectsOnlyBadInputs(t *testing.T) {
	t.Parallel()
	var batch, empty pebble.Batch
	if err := batch.Set([]byte("x"), []byte("one"), nil); err != nil {
		t.Fatal(err)
	}
	good := batch.Repr()
	badCount := bytes.Clone(good)
	binary.LittleEndian.PutUint32(badCount[8:12], 2)
	header := empty.Repr()
	for name, bad := range map[string][]byte{
		"short header":    {1, 2},
		"wrong count":     badCount,
		"truncated value": good[:len(good)-1],
		"missing key":     append(bytes.Clone(header), byte(pebble.InternalKeyKindSet)),
		"invalid kind":    append(bytes.Clone(header), 0xff),
		"unsupported SST": append(bytes.Clone(header), byte(pebble.InternalKeyKindIngestSST), 0),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			checkRejectedBatch(t, good, header, bad)
		})
	}
	bad := applyRequest(nil)
	if repr, valid := mergeApplyRequests([]*applyReq{bad}); repr != nil || len(valid) != 0 || len(bad.done) != 1 {
		t.Fatal("empty proposal after rejecting every input")
	}
}

func checkRejectedBatch(t *testing.T, good, header, bad []byte) {
	t.Helper()
	first, last := applyRequest(good), applyRequest(header)
	before, middle := applyRequest(bad), applyRequest(bad)
	repr, valid := mergeApplyRequests([]*applyReq{before, first, middle, last})
	if len(valid) != 2 || valid[0] != first || valid[1] != last || !bytes.Equal(repr, good) {
		t.Fatalf("invalid batch contaminated valid requests: %x", repr)
	}
	if len(first.done)+len(last.done) != 0 {
		t.Fatal("valid requests resolved before Raft")
	}
	for _, r := range []*applyReq{before, middle} {
		if len(r.done) != 1 || <-r.done == nil {
			t.Fatal("missing rejection")
		}
	}
}

func FuzzApplyBatch(f *testing.F) {
	var batch pebble.Batch
	if err := batch.Set([]byte("k"), []byte("value"), nil); err != nil {
		f.Fatal(err)
	}
	f.Add(batch.Repr())
	f.Add([]byte{1, 2})
	f.Add(batch.Repr()[:len(batch.Repr())-1])
	f.Fuzz(func(t *testing.T, raw []byte) {
		input := bytes.Clone(raw)
		req := applyRequest(input)
		got, valid := mergeApplyRequests([]*applyReq{req})
		if !bytes.Equal(raw, input) {
			t.Fatal("modified borrowed input")
		}
		if len(valid) == 0 {
			if got != nil || len(req.done) != 1 || <-req.done == nil {
				t.Fatal("invalid input must be rejected exactly once")
			}
			return
		}
		if len(req.done) != 0 || !bytes.Equal(got, raw) {
			t.Fatal("changed a valid proposal or acknowledged it before commit")
		}
	})
}
