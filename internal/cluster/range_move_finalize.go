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

const rangeMoveFinalizeStatePrefix = storage.Namespace + "cluster/range-move/finalize/"

type RangeMoveFinalizePhase string

const (
	RangeMoveFinalizePhaseCopying      RangeMoveFinalizePhase = phaseCopying
	RangeMoveFinalizePhaseCopied       RangeMoveFinalizePhase = phaseCopied
	RangeMoveFinalizePhaseVerified     RangeMoveFinalizePhase = phaseVerified
	RangeMoveFinalizePhasePublishing   RangeMoveFinalizePhase = phasePublishing
	RangeMoveFinalizePhasePublished    RangeMoveFinalizePhase = phasePublished
	RangeMoveFinalizePhaseCleanup      RangeMoveFinalizePhase = phaseCleanup
	RangeMoveFinalizePhaseDone         RangeMoveFinalizePhase = phaseDone
	RangeMoveFinalizePhaseVerifyFailed RangeMoveFinalizePhase = phaseVerifyFailed
)

type RangeMoveFinalizeRequest struct {
	SourceShardID uint32 `json:"sourceShardId"`
	TargetShardID uint32 `json:"targetShardId"`
	ExpectedEpoch uint64 `json:"expectedEpoch,omitempty"`
	TimeoutMS     int    `json:"timeoutMs,omitempty"`
}

type RangeMoveFinalizeState struct {
	SourceShardID      uint32                 `json:"sourceShardId"`
	TargetShardID      uint32                 `json:"targetShardId"`
	BeforeEpoch        uint64                 `json:"beforeEpoch"`
	AfterEpoch         uint64                 `json:"afterEpoch,omitempty"`
	SourceRangesBefore []placement.TokenRange `json:"sourceRangesBefore,omitempty"`
	SourceRangesAfter  []placement.TokenRange `json:"sourceRangesAfter,omitempty"`
	MovedRange         placement.TokenRange   `json:"movedRange"`
	Phase              RangeMoveFinalizePhase `json:"phase"`
	CopiedKeys         int64                  `json:"copiedKeys,omitempty"`
	CopiedCatalogKeys  int64                  `json:"copiedCatalogKeys,omitempty"`
	DeletedKeys        int64                  `json:"deletedKeys,omitempty"`
	Verification       SplitVerification      `json:"verification,omitempty"`
	UpdatedAtUnix      int64                  `json:"updatedAtUnix"`
	LastError          string                 `json:"lastError,omitempty"`
}

type RangeMoveFinalizeResult struct {
	SourceShardID      uint32                     `json:"sourceShardId"`
	TargetShardID      uint32                     `json:"targetShardId"`
	BeforeEpoch        uint64                     `json:"beforeEpoch"`
	AfterEpoch         uint64                     `json:"afterEpoch"`
	SourceRangesBefore []placement.TokenRange     `json:"sourceRangesBefore,omitempty"`
	SourceRangesAfter  []placement.TokenRange     `json:"sourceRangesAfter,omitempty"`
	MovedRange         placement.TokenRange       `json:"movedRange"`
	CopiedKeys         int64                      `json:"copiedKeys"`
	CopiedCatalogKeys  int64                      `json:"copiedCatalogKeys"`
	DeletedKeys        int64                      `json:"deletedKeys"`
	Phase              string                     `json:"phase,omitempty"`
	Verification       SplitVerification          `json:"verification,omitempty"`
	Placement          placement.PlacementCatalog `json:"placement"`
}

// FinalizeRangeMove moves the rows of the range from the source, and makes the
// target serve them. After an error, a second call goes on from where the first one
// stopped. This node must lead shard 0, the source and the target.
func (m *Manager) FinalizeRangeMove(ctx context.Context, req RangeMoveFinalizeRequest) (result RangeMoveFinalizeResult, err error) {
	timeout := finalizeTimeout(req.TimeoutMS)
	err = m.change(ctx, timeout, func(ctx context.Context, c *change) error {
		state, _, err := m.loadRangeMoveFinalizeState(req.SourceShardID, req.TargetShardID)
		if err != nil {
			return err
		}
		h := &handover{
			m: m, c: c, timeout: timeout,
			key:    rangeMoveFinalizeStateKey(req.SourceShardID, req.TargetShardID),
			fromID: req.SourceShardID,
			toID:   req.TargetShardID,
			last:   attempt{string(state.Phase), state.BeforeEpoch, state.AfterEpoch, state.MovedRange},
			moved:  moved{state.CopiedKeys, state.CopiedCatalogKeys, state.DeletedKeys, state.Verification, state.LastError},
		}
		h.plan = func(epoch uint64) (placement.TokenRange, placement.PlacementCatalog, error) {
			sourceIdx, targetIdx, source, target, sourceRangesAfter, err := validateFinalizeRangeMove(c.before, req)
			if err != nil {
				return placement.TokenRange{}, placement.PlacementCatalog{}, err
			}
			state = RangeMoveFinalizeState{
				SourceShardID:      req.SourceShardID,
				TargetShardID:      req.TargetShardID,
				BeforeEpoch:        c.before.Epoch,
				AfterEpoch:         state.AfterEpoch,
				SourceRangesBefore: source.Ranges,
				SourceRangesAfter:  sourceRangesAfter,
				MovedRange:         target.Ranges[0],
			}
			after := c.before.Clone()
			after.Shards[sourceIdx].Ranges = sourceRangesAfter
			after.Shards[sourceIdx].State = placement.ShardStateActive
			if len(sourceRangesAfter) == 0 {
				after.Shards[sourceIdx].State = placement.ShardStateDecommissioned
			}
			after.Shards[sourceIdx].Epoch = epoch
			after.Shards[targetIdx].State = placement.ShardStateActive
			after.Shards[targetIdx].Epoch = epoch
			return target.Ranges[0], after, nil
		}
		h.save = func(phase string) error {
			state.Phase = RangeMoveFinalizePhase(phase)
			state.AfterEpoch = max(state.AfterEpoch, h.publishing)
			state.CopiedKeys = h.moved.rows
			state.CopiedCatalogKeys = h.moved.catalogKeys
			state.DeletedKeys = h.moved.deleted
			state.Verification = h.moved.verification
			state.LastError = h.moved.failure
			return saveRangeMoveFinalizeState(c, state)
		}
		if err := h.run(ctx, req.ExpectedEpoch); err != nil {
			return err
		}
		result = rangeMoveFinalizeResultFromState(state, m.Placement())
		return nil
	})
	return result, err
}

func validateFinalizeRangeMove(cat placement.PlacementCatalog, req RangeMoveFinalizeRequest) (int, int, placement.ShardPlacement, placement.ShardPlacement, []placement.TokenRange, error) {
	if cat.Strategy != placement.PlacementStrategyTokenRange {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, nil, placement.InvalidPlan("finalize range_move requires %s placement, got %s", placement.PlacementStrategyTokenRange, cat.Strategy)
	}
	if req.ExpectedEpoch != 0 && req.ExpectedEpoch != cat.Epoch {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, nil, &StaleRouteError{ClientEpoch: req.ExpectedEpoch, CurrentEpoch: cat.Epoch}
	}
	sourceIdx, source, err := placement.FindShard(cat, req.SourceShardID)
	if err != nil {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, nil, err
	}
	targetIdx, target, err := placement.FindShard(cat, req.TargetShardID)
	if err != nil {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, nil, err
	}
	if source.ID == target.ID {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, nil, placement.InvalidPlan("range_move source and target shards must differ")
	}
	if source.State != placement.ShardStateMoving {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, nil, placement.InvalidPlan("source shard %d must be %s, got %s", source.ID, placement.ShardStateMoving, source.State)
	}
	if target.State != placement.ShardStateCreating {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, nil, placement.InvalidPlan("target shard %d must be %s, got %s", target.ID, placement.ShardStateCreating, target.State)
	}
	if len(target.Ranges) != 1 {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, nil, placement.InvalidPlan("finalize range_move requires exactly one target range")
	}
	sourceRangesAfter, err := placement.SubtractTokenRanges(source.Ranges, target.Ranges[0])
	if err != nil {
		return 0, 0, placement.ShardPlacement{}, placement.ShardPlacement{}, nil, fmt.Errorf("%w: range_move target range [%d,%d) is not owned by source shard %d", placement.ErrInvalidPlacementPlan, target.Ranges[0].Start, target.Ranges[0].End, source.ID)
	}
	return sourceIdx, targetIdx, source, target, sourceRangesAfter, nil
}

func rangeMoveFinalizeResultFromState(state RangeMoveFinalizeState, cat placement.PlacementCatalog) RangeMoveFinalizeResult {
	return RangeMoveFinalizeResult{
		SourceShardID:      state.SourceShardID,
		TargetShardID:      state.TargetShardID,
		BeforeEpoch:        state.BeforeEpoch,
		AfterEpoch:         state.AfterEpoch,
		SourceRangesBefore: append([]placement.TokenRange(nil), state.SourceRangesBefore...),
		SourceRangesAfter:  append([]placement.TokenRange(nil), state.SourceRangesAfter...),
		MovedRange:         state.MovedRange,
		CopiedKeys:         state.CopiedKeys,
		CopiedCatalogKeys:  state.CopiedCatalogKeys,
		DeletedKeys:        state.DeletedKeys,
		Phase:              string(state.Phase),
		Verification:       state.Verification,
		Placement:          cat.Clone(),
	}
}

func (m *Manager) RangeMoveFinalizeState(sourceShardID, targetShardID uint32) (RangeMoveFinalizeState, bool, error) {
	return m.loadRangeMoveFinalizeState(sourceShardID, targetShardID)
}

func (m *Manager) loadRangeMoveFinalizeState(sourceShardID, targetShardID uint32) (RangeMoveFinalizeState, bool, error) {
	shard0, ok := m.Shard(0)
	if !ok || shard0.Storage == nil {
		return RangeMoveFinalizeState{}, false, fmt.Errorf("cluster: shard 0 unavailable")
	}
	raw, err := shard0.Storage.Get(rangeMoveFinalizeStateKey(sourceShardID, targetShardID))
	if err == pebble.ErrNotFound {
		return RangeMoveFinalizeState{}, false, nil
	}
	if err != nil {
		return RangeMoveFinalizeState{}, false, err
	}
	var state RangeMoveFinalizeState
	if err := json.Unmarshal(raw, &state); err != nil {
		return RangeMoveFinalizeState{}, false, fmt.Errorf("decode range_move finalize state: %w", err)
	}
	return state, true, nil
}

func saveRangeMoveFinalizeState(c *change, state RangeMoveFinalizeState) error {
	state.UpdatedAtUnix = time.Now().Unix()
	raw, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encode range_move finalize state: %w", err)
	}
	return c.set(rangeMoveFinalizeStateKey(state.SourceShardID, state.TargetShardID), raw)
}

func rangeMoveFinalizeStateKey(sourceShardID, targetShardID uint32) []byte {
	return []byte(fmt.Sprintf("%s%d/%d", rangeMoveFinalizeStatePrefix, sourceShardID, targetShardID))
}
