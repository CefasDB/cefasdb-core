package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
)

const splitFinalizeStatePrefix = storage.Namespace + "cluster/split/finalize/"

type SplitFinalizePhase string

const (
	SplitFinalizePhaseCopying      SplitFinalizePhase = phaseCopying
	SplitFinalizePhaseCopied       SplitFinalizePhase = phaseCopied
	SplitFinalizePhaseVerified     SplitFinalizePhase = phaseVerified
	SplitFinalizePhasePublishing   SplitFinalizePhase = phasePublishing
	SplitFinalizePhasePublished    SplitFinalizePhase = phasePublished
	SplitFinalizePhaseCleanup      SplitFinalizePhase = phaseCleanup
	SplitFinalizePhaseDone         SplitFinalizePhase = phaseDone
	SplitFinalizePhaseVerifyFailed SplitFinalizePhase = phaseVerifyFailed
	SplitFinalizePhaseRolledBack   SplitFinalizePhase = "rolled_back"
)

type SplitFinalizeRequest struct {
	ParentShardID uint32 `json:"parentShardId"`
	ChildShardID  uint32 `json:"childShardId"`
	ExpectedEpoch uint64 `json:"expectedEpoch,omitempty"`
	TimeoutMS     int    `json:"timeoutMs,omitempty"`
	// WritesQuiesced has no effect: writes may go on during a split.
	WritesQuiesced bool `json:"writesQuiesced"`
}

type SplitRollbackRequest struct {
	ParentShardID uint32 `json:"parentShardId"`
	ChildShardID  uint32 `json:"childShardId"`
	ExpectedEpoch uint64 `json:"expectedEpoch,omitempty"`
	TimeoutMS     int    `json:"timeoutMs,omitempty"`
}

type SplitVerification struct {
	ParentCount    int64  `json:"parentCount"`
	ChildCount     int64  `json:"childCount"`
	ParentChecksum uint64 `json:"parentChecksum"`
	ChildChecksum  uint64 `json:"childChecksum"`
	Verified       bool   `json:"verified"`
}

type SplitFinalizeState struct {
	ParentShardID     uint32               `json:"parentShardId"`
	ChildShardID      uint32               `json:"childShardId"`
	BeforeEpoch       uint64               `json:"beforeEpoch"`
	AfterEpoch        uint64               `json:"afterEpoch,omitempty"`
	ParentRangeBefore placement.TokenRange `json:"parentRangeBefore"`
	ParentRangeAfter  placement.TokenRange `json:"parentRangeAfter"`
	ChildRange        placement.TokenRange `json:"childRange"`
	Phase             SplitFinalizePhase   `json:"phase"`
	CopiedKeys        int64                `json:"copiedKeys,omitempty"`
	CopiedCatalogKeys int64                `json:"copiedCatalogKeys,omitempty"`
	DeletedKeys       int64                `json:"deletedKeys,omitempty"`
	Verification      SplitVerification    `json:"verification,omitempty"`
	UpdatedAtUnix     int64                `json:"updatedAtUnix"`
	LastError         string               `json:"lastError,omitempty"`
}

type SplitFinalizeResult struct {
	ParentShardID     uint32                     `json:"parentShardId"`
	ChildShardID      uint32                     `json:"childShardId"`
	BeforeEpoch       uint64                     `json:"beforeEpoch"`
	AfterEpoch        uint64                     `json:"afterEpoch"`
	ParentRangeBefore placement.TokenRange       `json:"parentRangeBefore"`
	ParentRangeAfter  placement.TokenRange       `json:"parentRangeAfter"`
	ChildRange        placement.TokenRange       `json:"childRange"`
	CopiedKeys        int64                      `json:"copiedKeys"`
	CopiedCatalogKeys int64                      `json:"copiedCatalogKeys"`
	DeletedKeys       int64                      `json:"deletedKeys"`
	Phase             string                     `json:"phase,omitempty"`
	Verification      SplitVerification          `json:"verification,omitempty"`
	Placement         placement.PlacementCatalog `json:"placement"`
}

type SplitRollbackResult struct {
	ParentShardID      uint32                     `json:"parentShardId"`
	ChildShardID       uint32                     `json:"childShardId"`
	BeforeEpoch        uint64                     `json:"beforeEpoch"`
	AfterEpoch         uint64                     `json:"afterEpoch"`
	ChildRange         placement.TokenRange       `json:"childRange"`
	DeletedChildKeys   int64                      `json:"deletedChildKeys"`
	DeletedCatalogKeys int64                      `json:"deletedCatalogKeys"`
	Phase              string                     `json:"phase"`
	Placement          placement.PlacementCatalog `json:"placement"`
}

// FinalizeSplit moves the child's rows from the parent, and makes the child serve
// them. After an error, a second call goes on from where the first one stopped.
// This node must lead shard 0, the parent and the child.
func (m *Manager) FinalizeSplit(ctx context.Context, req SplitFinalizeRequest) (result SplitFinalizeResult, err error) {
	timeout := finalizeTimeout(req.TimeoutMS)
	err = m.change(ctx, timeout, func(ctx context.Context, c *change) error {
		state, _, err := m.loadSplitFinalizeState(req.ParentShardID, req.ChildShardID)
		if err != nil {
			return err
		}
		h := &handover{
			m: m, c: c, timeout: timeout,
			key:    splitFinalizeStateKey(req.ParentShardID, req.ChildShardID),
			fromID: req.ParentShardID,
			toID:   req.ChildShardID,
			last:   attempt{string(state.Phase), state.BeforeEpoch, state.AfterEpoch, state.ChildRange},
			moved:  moved{state.CopiedKeys, state.CopiedCatalogKeys, state.DeletedKeys, state.Verification, state.LastError},
		}
		h.plan = func(epoch uint64) (placement.TokenRange, placement.PlacementCatalog, error) {
			parentIdx, childIdx, parent, child, parentRangeAfter, err := validateFinalizeSplit(c.before, req)
			if err != nil {
				return placement.TokenRange{}, placement.PlacementCatalog{}, err
			}
			state = SplitFinalizeState{
				ParentShardID:     req.ParentShardID,
				ChildShardID:      req.ChildShardID,
				BeforeEpoch:       c.before.Epoch,
				AfterEpoch:        state.AfterEpoch,
				ParentRangeBefore: parent.Ranges[0],
				ParentRangeAfter:  parentRangeAfter,
				ChildRange:        child.Ranges[0],
			}
			after := c.before.Clone()
			after.Shards[parentIdx].Ranges = []placement.TokenRange{parentRangeAfter}
			after.Shards[parentIdx].State = placement.ShardStateActive
			after.Shards[parentIdx].Epoch = epoch
			after.Shards[childIdx].State = placement.ShardStateActive
			after.Shards[childIdx].Epoch = epoch
			return child.Ranges[0], after, nil
		}
		h.save = func(phase string) error {
			state.Phase = SplitFinalizePhase(phase)
			state.AfterEpoch = max(state.AfterEpoch, h.publishing)
			state.CopiedKeys = h.moved.rows
			state.CopiedCatalogKeys = h.moved.catalogKeys
			state.DeletedKeys = h.moved.deleted
			state.Verification = h.moved.verification
			state.LastError = h.moved.failure
			return saveSplitFinalizeState(c, state)
		}
		if err := h.run(ctx, req.ExpectedEpoch); err != nil {
			return err
		}
		result = splitFinalizeResultFromState(state, m.Placement())
		return nil
	})
	return result, err
}

// RollbackSplit gives up a split. The parent has kept every row.
func (m *Manager) RollbackSplit(ctx context.Context, req SplitRollbackRequest) (result SplitRollbackResult, err error) {
	timeout := finalizeTimeout(req.TimeoutMS)
	err = m.change(ctx, timeout, func(ctx context.Context, c *change) error {
		state, found, err := m.loadSplitFinalizeState(req.ParentShardID, req.ChildShardID)
		if err != nil {
			return err
		}
		h := &handover{m: m, c: c, timeout: timeout, fromID: req.ParentShardID, toID: req.ChildShardID, rng: state.ChildRange}
		switch state.Phase {
		case SplitFinalizePhasePublishing:
			if err := h.lead(ctx); err != nil {
				return err
			}
			if !h.sealed() {
				break
			}
			fallthrough
		case SplitFinalizePhasePublished, SplitFinalizePhaseCleanup, SplitFinalizePhaseDone:
			return placement.InvalidPlan("cannot roll back split after the child took over its rows; phase=%s", state.Phase)
		}
		parentIdx, childIdx, parent, child, _, err := validateFinalizeSplit(c.before, SplitFinalizeRequest{
			ParentShardID: req.ParentShardID,
			ChildShardID:  req.ChildShardID,
			ExpectedEpoch: req.ExpectedEpoch,
		})
		if err != nil {
			return err
		}
		key := splitFinalizeStateKey(req.ParentShardID, req.ChildShardID)
		if err := c.finished(key); err != nil {
			return err
		}
		if err := h.lead(ctx); err != nil {
			return err
		}
		deletedData, err := countKeys(h.to.Storage, storage.PrefixTables)
		if err != nil {
			return err
		}
		deletedCatalog, err := countKeys(h.to.Storage, storage.PrefixCatalog)
		if err != nil {
			return err
		}
		if err := h.empty(nil); err != nil {
			return fmt.Errorf("delete child data: %w", err)
		}

		after := placement.NextCatalog(c.before)
		after.Epoch = max(after.Epoch, state.AfterEpoch+1)
		after.Shards[parentIdx].State = placement.ShardStateActive
		after.Shards[parentIdx].Epoch = after.Epoch
		after.Shards[childIdx].State = placement.ShardStateDecommissioned
		after.Shards[childIdx].Ranges = nil
		after.Shards[childIdx].Epoch = after.Epoch
		if err := c.publish(after); err != nil {
			return err
		}
		if !found {
			state = SplitFinalizeState{
				ParentShardID:     req.ParentShardID,
				ChildShardID:      req.ChildShardID,
				BeforeEpoch:       c.before.Epoch,
				ParentRangeBefore: parent.Ranges[0],
				ParentRangeAfter:  parent.Ranges[0],
				ChildRange:        child.Ranges[0],
			}
		}
		state.AfterEpoch = after.Epoch
		state.Phase = SplitFinalizePhaseRolledBack
		if err := saveSplitFinalizeState(c, state); err != nil {
			return err
		}
		result = SplitRollbackResult{
			ParentShardID:      req.ParentShardID,
			ChildShardID:       req.ChildShardID,
			BeforeEpoch:        c.before.Epoch,
			AfterEpoch:         after.Epoch,
			ChildRange:         child.Ranges[0],
			DeletedChildKeys:   deletedData,
			DeletedCatalogKeys: deletedCatalog,
			Phase:              string(state.Phase),
			Placement:          m.Placement(),
		}
		return nil
	})
	return result, err
}

func countKeys(db *pebble.DB, bounds func() (lower, upper []byte)) (n int64, err error) {
	it, err := db.Iter(bounds())
	if err != nil {
		return 0, err
	}
	for ok := it.First(); ok; ok = it.Next() {
		n++
	}
	return n, it.Close()
}

func splitFinalizeResultFromState(state SplitFinalizeState, placement placement.PlacementCatalog) SplitFinalizeResult {
	return SplitFinalizeResult{
		ParentShardID:     state.ParentShardID,
		ChildShardID:      state.ChildShardID,
		BeforeEpoch:       state.BeforeEpoch,
		AfterEpoch:        state.AfterEpoch,
		ParentRangeBefore: state.ParentRangeBefore,
		ParentRangeAfter:  state.ParentRangeAfter,
		ChildRange:        state.ChildRange,
		CopiedKeys:        state.CopiedKeys,
		CopiedCatalogKeys: state.CopiedCatalogKeys,
		DeletedKeys:       state.DeletedKeys,
		Phase:             string(state.Phase),
		Verification:      state.Verification,
		Placement:         placement.Clone(),
	}
}

func validateFinalizeSplit(cat placement.PlacementCatalog, req SplitFinalizeRequest) (int, int, placement.ShardPlacement, placement.ShardPlacement, placement.TokenRange, error) {
	if cat.Strategy != placement.PlacementStrategyTokenRange {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, placement.TokenRange{}, placement.InvalidPlan("finalize split requires %s placement, got %s", placement.PlacementStrategyTokenRange, cat.Strategy)
	}
	if req.ExpectedEpoch != 0 && req.ExpectedEpoch != cat.Epoch {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, placement.TokenRange{}, &StaleRouteError{ClientEpoch: req.ExpectedEpoch, CurrentEpoch: cat.Epoch}
	}
	parentIdx, parent, err := placement.FindShard(cat, req.ParentShardID)
	if err != nil {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, placement.TokenRange{}, err
	}
	childIdx, child, err := placement.FindShard(cat, req.ChildShardID)
	if err != nil {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, placement.TokenRange{}, err
	}
	if parent.State != placement.ShardStateSplitting {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, placement.TokenRange{}, placement.InvalidPlan("parent shard %d must be %s, got %s", parent.ID, placement.ShardStateSplitting, parent.State)
	}
	if child.State != placement.ShardStateCreating {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, placement.TokenRange{}, placement.InvalidPlan("child shard %d must be %s, got %s", child.ID, placement.ShardStateCreating, child.State)
	}
	if len(parent.Ranges) != 1 || len(child.Ranges) != 1 {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, placement.TokenRange{}, placement.InvalidPlan("finalize split requires exactly one parent range and one child range")
	}
	parentRange := parent.Ranges[0]
	childRange := child.Ranges[0]
	if childRange.End != parentRange.End {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, placement.TokenRange{}, placement.InvalidPlan("child range [%d,%d) must end at parent range end %d", childRange.Start, childRange.End, parentRange.End)
	}
	if !placement.TokenStrictlyInside(parentRange, childRange.Start) {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, placement.TokenRange{}, placement.InvalidPlan("child range start %d is outside parent range [%d,%d)", childRange.Start, parentRange.Start, parentRange.End)
	}
	parentRangeAfter, expectedChild := placement.SplitRange(parentRange, childRange.Start)
	if expectedChild != childRange {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, placement.TokenRange{}, placement.InvalidPlan("child range [%d,%d) does not match parent suffix [%d,%d)", childRange.Start, childRange.End, expectedChild.Start, expectedChild.End)
	}
	return parentIdx, childIdx, parent, child, parentRangeAfter, nil
}

func (m *Manager) SplitFinalizeState(parentShardID, childShardID uint32) (SplitFinalizeState, bool, error) {
	return m.loadSplitFinalizeState(parentShardID, childShardID)
}

func (m *Manager) loadSplitFinalizeState(parentShardID, childShardID uint32) (SplitFinalizeState, bool, error) {
	shard0, ok := m.Shard(0)
	if !ok || shard0.Storage == nil {
		return SplitFinalizeState{}, false, fmt.Errorf("cluster: shard 0 unavailable")
	}
	raw, err := shard0.Storage.Get(splitFinalizeStateKey(parentShardID, childShardID))
	if err == pebble.ErrNotFound {
		return SplitFinalizeState{}, false, nil
	}
	if err != nil {
		return SplitFinalizeState{}, false, err
	}
	var state SplitFinalizeState
	if err := json.Unmarshal(raw, &state); err != nil {
		return SplitFinalizeState{}, false, fmt.Errorf("decode split finalize state: %w", err)
	}
	return state, true, nil
}

func saveSplitFinalizeState(c *change, state SplitFinalizeState) error {
	state.UpdatedAtUnix = time.Now().Unix()
	raw, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encode split finalize state: %w", err)
	}
	return c.set(splitFinalizeStateKey(state.ParentShardID, state.ChildShardID), raw)
}

func splitFinalizeStateKey(parentShardID, childShardID uint32) []byte {
	return []byte(fmt.Sprintf("%s%d/%d", splitFinalizeStatePrefix, parentShardID, childShardID))
}
