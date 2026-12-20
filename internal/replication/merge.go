package replication

import (
	"errors"
	"fmt"
	"math"

	pebbledb "github.com/cockroachdb/pebble"
)

// Drain only ready writers. Replicate keeps each repr live and immutable
// until we send its result. Never reuse the returned slice across futures.
func drainApplyRequests(first *applyReq, queue <-chan *applyReq) []*applyReq {
	reqs := []*applyReq{first}
	for len(reqs) < raftMergeBatch {
		select {
		case r := <-queue:
			reqs = append(reqs, r)
		default:
			return reqs
		}
	}
	return reqs
}

func rejectApplyRequests(reqs []*applyReq, err error) {
	for _, r := range reqs {
		r.done <- err
	}
}

// mergeApplyRequests consumes reqs in FIFO order. Invalid requests get
// their own error and never enter the proposal. The returned bytes belong
// to Raft, independent of the writers' batches and Pebble's batch pool.
func mergeApplyRequests(reqs []*applyReq) ([]byte, []*applyReq) {
	// The sum includes redundant headers (at most 127). This upper bound
	// avoids relying on the layout of Pebble's batch header.
	size := 0
	valid := reqs[:0]
	for _, r := range reqs {
		if len(r.repr) > math.MaxInt-size {
			rejectApplyRequests(reqs, errors.New("raft apply: merged batch too large"))
			return nil, nil
		}
		size += len(r.repr)
	}

	// Use standalone batches. A DB-backed batch may retain its buffer or
	// overwrite the header on Close. src only borrows the input for Apply.
	var merged, src pebbledb.Batch
	for _, r := range reqs {
		if err := readApplyBatch(&src, r.repr); err != nil {
			r.done <- fmt.Errorf("raft apply: invalid batch: %w", err)
			continue
		}
		if len(valid) == 0 {
			buf := make([]byte, len(r.repr), size)
			copy(buf, r.repr)
			if err := merged.SetRepr(buf); err != nil {
				r.done <- fmt.Errorf("raft apply: setrepr first: %w", err)
				continue
			}
		} else if err := merged.Apply(&src, nil); err != nil {
			r.done <- fmt.Errorf("raft apply: merge: %w", err)
			continue
		}
		valid = append(valid, r)
	}
	if len(valid) == 0 {
		return nil, nil
	}
	return merged.Repr(), valid
}

// A standalone Batch.SetRepr checks only the header. Walk each input once
// before appending so one corrupt record cannot spill into the next batch.
func readApplyBatch(src *pebbledb.Batch, repr []byte) (err error) {
	if err := src.SetRepr(repr); err != nil {
		return fmt.Errorf("read batch header: %w", err)
	}
	// Pebble v1.1's BatchReader can panic on a truncated length varint.
	defer func() {
		if recover() != nil {
			err = pebbledb.ErrInvalidBatch
		}
	}()
	it := src.Reader()
	var count uint32
	for len(it) != 0 {
		kind, _, _, ok, err := it.Next()
		if err != nil {
			return fmt.Errorf("read batch record: %w", err)
		}
		if !ok || kind == pebbledb.InternalKeyKindIngestSST {
			return pebbledb.ErrInvalidBatch
		}
		if kind != pebbledb.InternalKeyKindLogData {
			count++
		}
	}
	if count != src.Count() {
		return pebbledb.ErrInvalidBatch
	}
	return nil
}
