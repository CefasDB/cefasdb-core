package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/CefasDb/cefasdb/internal/placement"
	craft "github.com/CefasDb/cefasdb/internal/replication"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
)

// A change is the right to change the placement. Only the leader of shard 0 has
// it, one change at a time, and what the change writes there counts only while
// that node still leads in the same term. So a change starts from the outcome of
// the one before, and none is lost.
type change struct {
	m      *Manager
	shard0 *Shard
	term   uint64
	before placement.PlacementCatalog // the one that the node uses
	// published is the epoch of the placement that shard 0 has, or 0. The one that
	// the node uses can be newer: see handover.
	published uint64
}

// change runs do with the right to change the placement. If another node leads
// shard 0, the error is a pebble.NotLeaderError.
func (m *Manager) change(ctx context.Context, timeout time.Duration, do func(context.Context, *change) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(m.ctx, cancel)()
	select {
	case m.changing <- struct{}{}:
		defer func() { <-m.changing }()
	case <-ctx.Done():
		return fmt.Errorf("cluster: wait for another change of the placement: %w", ctx.Err())
	}
	c := &change{m: m, shard0: m.now.Load().shards[0]}
	var err error
	if c.term, err = m.lead(ctx, c.shard0, timeout); err != nil {
		return err
	}
	if err := m.RefreshPlacement(); err != nil {
		return err
	}
	c.before = m.now.Load().cat
	raw, err := c.shard0.Storage.Get(placementSystemKey)
	if err == nil {
		var cat placement.PlacementCatalog
		cat, err = placement.ParsePlacement(raw)
		c.published = cat.Epoch
	}
	if err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return err
	}
	return do(ctx, c)
}

// lead returns the term in which this node leads a shard. By then, its store has
// every write of the terms before.
func (m *Manager) lead(ctx context.Context, sh *Shard, timeout time.Duration) (uint64, error) {
	if sh.Storage == nil {
		return 0, fmt.Errorf("cluster: shard %d is not open on this node", sh.ID)
	}
	if sh.Raft == nil {
		return 0, nil
	}
	term := sh.Raft.Term()
	return term, sh.Storage.ReadBarrierCtx(ctx, timeout)
}

// stillLeads returns an error unless this node has led shard 0 since the change
// began, so that its store has the current catalog.
func (c *change) stillLeads(ctx context.Context, timeout time.Duration) error {
	term, err := c.m.lead(ctx, c.shard0, timeout)
	if err == nil && term != c.term {
		err = fmt.Errorf("cluster: the leader of shard 0 changed: %w", pebble.ErrNotLeader)
	}
	return err
}

func (c *change) set(key, value []byte) error {
	err := c.shard0.Storage.SetInTerm(key, value, c.term)
	if errors.Is(err, craft.ErrTermChanged) || errors.Is(err, craft.ErrNotLeader) {
		return fmt.Errorf("cluster: the leader of shard 0 changed: %w (%v)", pebble.ErrNotLeader, err)
	}
	return err
}

// publish makes after the placement of the cluster.
func (c *change) publish(after placement.PlacementCatalog) error {
	raw, err := placement.EncodePlacement(after)
	if err != nil {
		return err
	}
	if err := c.set(placementSystemKey, raw); err != nil {
		return err
	}
	return c.m.follow(after)
}

// finished returns an error if a split or a range move stopped where only itself
// can tell on which shard its partitions are. No other change can start then.
// self is the key of the one that asks, if any.
func (c *change) finished(self []byte) error {
	states, err := handoverStates(c.shard0.Storage)
	if err != nil {
		return err
	}
	for _, state := range states {
		if state.Phase == phasePublishing && state.AfterEpoch > c.published && !bytes.Equal(state.key, self) {
			return placement.InvalidPlan("the move of rows from shard %d to shard %d stopped before its end: finalize it first", state.from, state.to)
		}
	}
	return nil
}

// handoverState is what shard 0 has of a split or a range move, whichever it is.
type handoverState struct {
	key        []byte
	from, to   uint32
	Phase      string `json:"phase"`
	AfterEpoch uint64 `json:"afterEpoch"`
}

func handoverStates(shard0 *pebble.DB) ([]handoverState, error) {
	var out []handoverState
	for _, prefix := range []string{splitFinalizeStatePrefix, rangeMoveFinalizeStatePrefix} {
		it, err := shard0.Iter([]byte(prefix), []byte(prefix+"\xff"))
		if err != nil {
			return nil, err
		}
		for ok := it.First(); ok && err == nil; ok = it.Next() {
			state := handoverState{key: bytes.Clone(it.Key())}
			if err = json.Unmarshal(it.Value(), &state); err == nil {
				_, err = fmt.Sscanf(string(state.key[len(prefix):]), "%d/%d", &state.from, &state.to)
			}
			if err != nil {
				err = fmt.Errorf("decode %s: %w", state.key, err)
			}
			out = append(out, state)
		}
		if closeErr := it.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
