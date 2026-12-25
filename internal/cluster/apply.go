// Package cluster: ApplyPlacement and its validators.
//
// Split off from planner.go to keep that file under the playbook
// §1 ≤ 500 LOC cap. ApplyPlacement is the runtime path that executes
// a previously-built placement.PlacementPlan, including the four per-operation
// validators (split, range-move, decommission, plus the generic
// gate) and the small same*-comparison helpers they rely on.
package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/CefasDb/cefasdb/internal/core/model"
	"github.com/CefasDb/cefasdb/internal/placement"
)

// ApplyPlacement carries out a plan. A split or a range move only gets ready: its
// finalize step moves the rows.
func (m *Manager) ApplyPlacement(ctx context.Context, req placement.PlacementApplyRequest) (result placement.PlacementApplyResult, err error) {
	timeout := applyTimeout(req.TimeoutMS)
	err = m.change(ctx, timeout, func(ctx context.Context, c *change) error {
		plan := req.Plan
		plan.Before = withCurrent(plan.Before, c.before)
		plan.Before.UpdatedAtUnix = c.before.UpdatedAtUnix
		plan.After = withCurrent(plan.After, c.before)
		moves := plan.Operation == placement.PlacementOperationSplit || plan.Operation == placement.PlacementOperationRangeMove
		if moves && samePlacement(c.before, plan.After) {
			// The plan was applied before.
			if req.ExpectedEpoch != 0 && req.ExpectedEpoch != c.before.Epoch && req.ExpectedEpoch != plan.BeforeEpoch {
				return &StaleRouteError{ClientEpoch: req.ExpectedEpoch, CurrentEpoch: c.before.Epoch}
			}
			result = applyResult(plan, c.before.Epoch, "already_applied")
			return nil
		}
		req.Plan = plan
		if err := validateApplyRequest(c.before, req); err != nil {
			return err
		}
		if err := c.finished(nil); err != nil {
			return err
		}
		if !moves && plan.Operation != placement.PlacementOperationDecommission { // those only change the placement
			if err := m.executeSteps(ctx, plan.Steps, timeout); err != nil {
				return err
			}
		}
		if err := c.publish(plan.After); err != nil {
			return err
		}
		result = applyResult(plan, c.before.Epoch, "ok")
		return nil
	})
	return result, err
}

func applyResult(plan placement.PlacementPlan, beforeEpoch uint64, status string) placement.PlacementApplyResult {
	steps := make([]placement.PlacementApplyStep, 0, len(plan.Steps))
	for _, step := range plan.Steps {
		done := status
		if plan.Operation == placement.PlacementOperationRangeMove && step.Action != "create_shard" && step.Action != "target_membership" {
			done = "pending_finalize"
		}
		steps = append(steps, placement.PlacementApplyStep{
			Action:  step.Action,
			ShardID: step.ShardID,
			NodeID:  step.NodeID,
			Status:  done,
			Detail:  step.Detail,
		})
	}
	return placement.PlacementApplyResult{
		Operation:   plan.Operation,
		BeforeEpoch: beforeEpoch,
		AfterEpoch:  plan.After.Epoch,
		Steps:       steps,
		Placement:   plan.After.Clone(),
	}
}

// withCurrent returns the placement of a plan with all that no plan changes as the
// current one has it. A plan that came over gRPC lacks the fences of the shards. And
// until the first change, each node has a placement of its own, with the time of its
// start and only its own capacity: the plan of another node would never fit.
func withCurrent(cat, current placement.PlacementCatalog) placement.PlacementCatalog {
	cat = cat.Clone()
	for i := range cat.Shards {
		cat.Shards[i].Fence = 0
		if _, now, err := placement.FindShard(current, cat.Shards[i].ID); err == nil {
			cat.Shards[i].Fence = now.Fence
		}
	}
	for id, node := range cat.Nodes {
		if now, ok := current.Nodes[id]; ok {
			node.Capacity, node.LastSeenUnix = now.Capacity, now.LastSeenUnix
			cat.Nodes[id] = node
		}
	}
	return cat
}

func validateApplyRequest(current placement.PlacementCatalog, req placement.PlacementApplyRequest) error {
	plan := req.Plan
	if plan.Operation != placement.PlacementOperationMove && plan.Operation != placement.PlacementOperationDrain && plan.Operation != placement.PlacementOperationSplit && plan.Operation != placement.PlacementOperationRangeMove && plan.Operation != placement.PlacementOperationDecommission {
		return placement.InvalidPlan("apply supports split, move, range_move, drain and decommission plans only, got %q", plan.Operation)
	}
	if plan.RequiresRestart {
		return placement.InvalidPlan("plan requires restart and cannot be applied online")
	}
	if plan.RequiresDataCopy && plan.Operation != placement.PlacementOperationSplit && plan.Operation != placement.PlacementOperationRangeMove {
		return placement.InvalidPlan("plan requires data copy and cannot be applied online")
	}
	if !plan.ApplySupported {
		return placement.InvalidPlan("plan is not marked apply-supported")
	}
	if req.ExpectedEpoch != 0 && req.ExpectedEpoch != current.Epoch {
		return &StaleRouteError{ClientEpoch: req.ExpectedEpoch, CurrentEpoch: current.Epoch}
	}
	if plan.BeforeEpoch != current.Epoch || plan.Before.Epoch != current.Epoch {
		return &StaleRouteError{ClientEpoch: plan.BeforeEpoch, CurrentEpoch: current.Epoch}
	}
	if !samePlacement(current, plan.Before) {
		return placement.InvalidPlan("plan before catalog does not match current placement")
	}
	if plan.After.Epoch <= current.Epoch {
		return placement.InvalidPlan("after epoch %d must be greater than current epoch %d", plan.After.Epoch, current.Epoch)
	}
	if plan.Operation == placement.PlacementOperationSplit {
		return validateSplitApplyRequest(current, plan)
	}
	if plan.Operation == placement.PlacementOperationRangeMove {
		return validateRangeMoveApplyRequest(current, plan)
	}
	if plan.Operation == placement.PlacementOperationDecommission {
		return validateDecommissionApplyRequest(current, plan)
	}
	if len(plan.After.Shards) != len(current.Shards) {
		return placement.InvalidPlan("apply cannot change shard count: before=%d after=%d", len(current.Shards), len(plan.After.Shards))
	}
	if err := placement.ValidatePlacement(plan.After); err != nil {
		return err
	}
	return nil
}

func validateDecommissionApplyRequest(current placement.PlacementCatalog, plan placement.PlacementPlan) error {
	if plan.RequiresDataCopy {
		return placement.InvalidPlan("decommission apply must not require data copy")
	}
	if len(plan.After.Shards) != len(current.Shards) {
		return placement.InvalidPlan("decommission apply cannot change shard count: before=%d after=%d", len(current.Shards), len(plan.After.Shards))
	}
	if err := placement.ValidatePlacement(plan.After); err != nil {
		return err
	}

	var target string
	for id, beforeNode := range current.Nodes {
		afterNode, ok := plan.After.Nodes[id]
		if !ok {
			return placement.InvalidPlan("decommission apply cannot remove node %q from placement", id)
		}
		if beforeNode.State == afterNode.State {
			continue
		}
		if target != "" {
			return placement.InvalidPlan("decommission apply can change one node state only")
		}
		if beforeNode.State != placement.NodeStateDraining || afterNode.State != placement.NodeStateDecommissioned {
			return placement.InvalidPlan("decommission apply requires node %q to transition %s -> %s, got %s -> %s", id, placement.NodeStateDraining, placement.NodeStateDecommissioned, beforeNode.State, afterNode.State)
		}
		target = id
	}
	for id := range plan.After.Nodes {
		if _, ok := current.Nodes[id]; !ok {
			return placement.InvalidPlan("decommission apply cannot add node %q", id)
		}
	}
	if target == "" {
		return placement.InvalidPlan("decommission apply found no node state transition")
	}
	targetNodeID, err := model.NewNodeID(target)
	if err != nil {
		return placement.InvalidPlan("decommission apply target node %q is invalid: %v", target, err)
	}
	if blockers := placement.PlacementNodeActiveReferences(current, targetNodeID); len(blockers) > 0 {
		return placement.InvalidPlan("node %q still has active placement references: %s", target, strings.Join(blockers, "; "))
	}
	for i, before := range current.Shards {
		after := plan.After.Shards[i]
		if before.ID != after.ID || before.State != after.State || before.Epoch != after.Epoch || before.LeaderHint != after.LeaderHint || !sameTokenRanges(before.Ranges, after.Ranges) || !sameStringSet(before.Voters, after.Voters) || !sameStringSet(before.NonVoters, after.NonVoters) {
			return placement.InvalidPlan("decommission apply cannot change shard %d placement", before.ID)
		}
	}
	return nil
}

func validateRangeMoveApplyRequest(current placement.PlacementCatalog, plan placement.PlacementPlan) error {
	if !plan.RequiresDataCopy {
		return placement.InvalidPlan("range_move apply expects a transition plan that still requires data copy")
	}
	if len(plan.After.Shards) != len(current.Shards)+1 {
		return placement.InvalidPlan("range_move apply expects exactly one target shard: before=%d after=%d", len(current.Shards), len(plan.After.Shards))
	}
	sourceIdx := -1
	var sourceBefore, sourceAfter placement.ShardPlacement
	for i, before := range current.Shards {
		after := plan.After.Shards[i]
		if before.ID != after.ID {
			return placement.InvalidPlan("range_move apply requires existing shard order to remain stable")
		}
		if after.State == placement.ShardStateMoving {
			if sourceIdx >= 0 {
				return placement.InvalidPlan("range_move apply found more than one moving source")
			}
			sourceIdx = i
			sourceBefore = before
			sourceAfter = after
		}
	}
	if sourceIdx < 0 {
		return placement.InvalidPlan("range_move apply requires one source shard in %s state", placement.ShardStateMoving)
	}
	target := plan.After.Shards[len(plan.After.Shards)-1]
	if target.ID != uint32(len(current.Shards)) {
		return placement.InvalidPlan("range_move target shard id must be %d, got %d", len(current.Shards), target.ID)
	}
	if sourceAfter.ID != sourceBefore.ID || sourceAfter.State != placement.ShardStateMoving {
		return placement.InvalidPlan("range_move source shard %d must transition to %s", sourceBefore.ID, placement.ShardStateMoving)
	}
	if !sameTokenRanges(sourceAfter.Ranges, sourceBefore.Ranges) {
		return placement.InvalidPlan("range_move source ranges must not shrink before finalization")
	}
	if target.State != placement.ShardStateCreating {
		return placement.InvalidPlan("range_move target shard %d must be %s, got %s", target.ID, placement.ShardStateCreating, target.State)
	}
	if len(target.Ranges) != 1 {
		return placement.InvalidPlan("range_move target shard %d requires exactly one pending range", target.ID)
	}
	if _, err := placement.SubtractTokenRanges(sourceBefore.Ranges, target.Ranges[0]); err != nil {
		return fmt.Errorf("%w: range_move target range [%d,%d) is not owned by source shard %d", placement.ErrInvalidPlacementPlan, target.Ranges[0].Start, target.Ranges[0].End, sourceBefore.ID)
	}
	if err := placement.ValidatePlacement(plan.After); err != nil {
		return err
	}
	return nil
}

func validateSplitApplyRequest(current placement.PlacementCatalog, plan placement.PlacementPlan) error {
	if !plan.RequiresDataCopy {
		return placement.InvalidPlan("split apply expects a transition plan that still requires data copy")
	}
	if len(plan.After.Shards) != len(current.Shards)+1 {
		return placement.InvalidPlan("split apply expects exactly one new shard: before=%d after=%d", len(current.Shards), len(plan.After.Shards))
	}
	parentIdx := -1
	var parentBefore, parentAfter placement.ShardPlacement
	for i, before := range current.Shards {
		after := plan.After.Shards[i]
		if before.ID != after.ID {
			return placement.InvalidPlan("split apply requires existing shard order to remain stable")
		}
		if after.State == placement.ShardStateSplitting {
			if parentIdx >= 0 {
				return placement.InvalidPlan("split apply found more than one splitting parent")
			}
			parentIdx = i
			parentBefore = before
			parentAfter = after
		}
	}
	if parentIdx < 0 {
		return placement.InvalidPlan("split apply requires one parent shard in %s state", placement.ShardStateSplitting)
	}
	child := plan.After.Shards[len(plan.After.Shards)-1]
	if child.ID != uint32(len(current.Shards)) {
		return placement.InvalidPlan("split child shard id must be %d, got %d", len(current.Shards), child.ID)
	}
	if parentAfter.ID != parentBefore.ID || parentAfter.State != placement.ShardStateSplitting {
		return placement.InvalidPlan("split parent shard %d must transition to %s", parentBefore.ID, placement.ShardStateSplitting)
	}
	if child.State != placement.ShardStateCreating {
		return placement.InvalidPlan("split child shard %d must be %s, got %s", child.ID, placement.ShardStateCreating, child.State)
	}
	if len(parentBefore.Ranges) != 1 || len(parentAfter.Ranges) != 1 || len(child.Ranges) != 1 {
		return placement.InvalidPlan("split apply requires one parent range and one child range")
	}
	if parentBefore.Ranges[0] != parentAfter.Ranges[0] {
		return placement.InvalidPlan("split parent range must not shrink before finalization")
	}
	if child.Ranges[0].End != parentBefore.Ranges[0].End || !placement.TokenStrictlyInside(parentBefore.Ranges[0], child.Ranges[0].Start) {
		return placement.InvalidPlan("split child range [%d,%d) must be a suffix of parent range [%d,%d)", child.Ranges[0].Start, child.Ranges[0].End, parentBefore.Ranges[0].Start, parentBefore.Ranges[0].End)
	}
	if err := placement.ValidatePlacement(plan.After); err != nil {
		return err
	}
	return nil
}

func samePlacement(a, b placement.PlacementCatalog) bool {
	encA, errA := placement.EncodePlacement(a)
	encB, errB := placement.EncodePlacement(b)
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(encA, encB)
}

func sameTokenRanges(a, b []placement.TokenRange) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sameStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	a = append([]string(nil), a...)
	b = append([]string(nil), b...)
	sort.Strings(a)
	sort.Strings(b)
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// finalizeTimeout is how long a step of a split or a range move may wait for the
// other nodes. A new shard needs it to choose its first leader.
func finalizeTimeout(timeoutMS int) time.Duration {
	if timeoutMS <= 0 {
		return 10 * time.Second
	}
	return time.Duration(timeoutMS) * time.Millisecond
}

func applyTimeout(timeoutMS int) time.Duration {
	if timeoutMS <= 0 {
		return 5 * time.Second
	}
	return time.Duration(timeoutMS) * time.Millisecond
}

// executeSteps carries out the steps of a move or a drain, or none of them if it can see that
// it would not get to the end.
func (m *Manager) executeSteps(ctx context.Context, steps []placement.PlacementPlanStep, timeout time.Duration) error {
	err := m.canExecute(steps)
	until := time.Now().Add(min(timeout, 2*time.Second)) // a new leader has not heard of all the voters yet
	for ; err != nil && time.Now().Before(until) && ctx.Err() == nil; err = m.canExecute(steps) {
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		return err
	}
	for _, step := range steps {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := m.executePlacementStep(step, timeout); err != nil {
			return err
		}
	}
	return nil
}

// canExecute returns an error if some steps would end half-way. The groups would not be
// what the placement says then, and a shard could have no leader for ever.
//
//   - Only the leader of a shard can change its voters, so this node must lead them all.
//   - After each step, more than half of the voters must answer. A new voter does not. It
//     opens its replica when the placement says so, which is after the last step.
func (m *Manager) canExecute(steps []placement.PlacementPlanStep) error {
	groups := make(map[uint32][]string)
	for _, step := range steps {
		if step.ShardID == nil {
			return placement.InvalidPlan("step %q requires shardId", step.Action)
		}
		shard, ok := m.Shard(*step.ShardID)
		if !ok || shard.Raft == nil {
			return fmt.Errorf("cluster: shard %d has no raft group", *step.ShardID)
		}
		if !shard.Raft.IsLeader() {
			return fmt.Errorf("%w: it changes the voters of shard %d, which node %q leads, not %q",
				ErrOneLeader, shard.ID, leaderOf(shard), m.cfg.SelfID)
		}
		all, answer := shard.Raft.Voters()
		voters, begun := groups[shard.ID]
		if !begun {
			voters = all
		}
		voters = slices.DeleteFunc(slices.Clone(voters), func(id string) bool { return id == step.NodeID && step.Action != "wait_catchup" })
		if step.Action == "add_voter" {
			voters = append(voters, step.NodeID)
		}
		groups[shard.ID] = voters
		silent := slices.DeleteFunc(slices.Clone(voters), func(id string) bool { return slices.Contains(answer, id) })
		if 2*len(silent) >= len(voters) {
			return placement.InvalidPlan("shard %d would have no leader any more after %s %s: its voters would be %q, and %q do not answer, as a new one has no replica yet",
				shard.ID, step.Action, step.NodeID, voters, silent)
		}
	}
	return nil
}

// ErrOneLeader means that a node cannot apply a plan because it does not lead all the shards
// that the plan changes.
var ErrOneLeader = errors.New("cluster: one node must lead all the shards whose voters a plan changes")

func (m *Manager) executePlacementStep(step placement.PlacementPlanStep, timeout time.Duration) error {
	switch step.Action {
	case "add_voter", "remove_voter", "wait_catchup":
	default:
		return placement.InvalidPlan("unsupported apply step %q", step.Action)
	}
	if step.ShardID == nil {
		return placement.InvalidPlan("step %q requires shardId", step.Action)
	}
	shard, ok := m.Shard(*step.ShardID)
	if !ok || shard.Raft == nil {
		return fmt.Errorf("cluster: shard %d has no raft group", *step.ShardID)
	}
	switch step.Action {
	case "add_voter":
		if step.NodeID == "" || step.Addr == "" {
			return placement.InvalidPlan("add_voter requires nodeId and addr")
		}
		return shard.Raft.AddVoter(step.NodeID, step.Addr, timeout)
	case "remove_voter":
		if step.NodeID == "" {
			return placement.InvalidPlan("remove_voter requires nodeId")
		}
		return shard.Raft.RemoveServer(step.NodeID, timeout)
	case "wait_catchup":
		return shard.Raft.Barrier(timeout)
	default:
		return nil
	}
}
