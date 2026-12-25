package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/CefasDb/cefasdb/internal/placement"
	craft "github.com/CefasDb/cefasdb/internal/replication"
)

const (
	leaderHintReconcileWindow   = 30 * time.Second
	leaderHintReconcileInterval = 250 * time.Millisecond
	leaderHintTransferTimeout   = 5 * time.Second
)

// startLeaderHintReconciliation applies the leader hints of some shards, all of
// them if there are none, until each has its hinted leader or the window ends.
func (m *Manager) startLeaderHintReconciliation(shards ...uint32) {
	if len(m.hintedShards(shards)) == 0 {
		return
	}
	m.background.Go(func() {
		ctx, cancel := context.WithTimeout(m.ctx, leaderHintReconcileWindow)
		defer cancel()
		for pause := leaderHintReconcileInterval; ; {
			if err := m.applyLeaderHints(ctx, shards); errors.Is(err, craft.ErrTransferFailed) {
				pause *= 2 // the shard took no writes for as long as the attempt
			}
			if m.leaderHintsSatisfied(shards) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(pause):
			}
		}
	})
}

// ApplyLeaderHints asks any locally-led shard to transfer leadership to
// the placement catalog's hinted voter. Followers skip the shard; the
// same reconciliation runs on every node during startup, so whichever
// process currently leads a shard performs the handoff. A hinted voter
// that gave its lead away gets it back after it was restarted.
//
// It does nothing during a handover: see gatherLeads.
func (m *Manager) ApplyLeaderHints(ctx context.Context) error {
	return m.applyLeaderHints(ctx, nil)
}

func (m *Manager) applyLeaderHints(ctx context.Context, shards []uint32) error {
	v := m.now.Load()
	if source, _ := m.movingShards(v); source != nil {
		return nil
	}
	var errs []error
	for _, sh := range m.hintedShards(shards) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if leader := leaderOf(sh); leader == "" || leader == sh.LeaderHint || !sh.Raft.IsLeader() {
			continue
		}
		if len(shards) == 0 && sh.Raft.GaveLead(sh.LeaderHint) { // after a handover it did so for that
			continue
		}
		addr := leaderHintRaftAddr(v.cat, sh.LeaderHint)
		if addr == "" {
			errs = append(errs, fmt.Errorf("shard %d: leader hint %q has no raft address", sh.ID, sh.LeaderHint))
			continue
		}
		if err := giveLead(sh, sh.LeaderHint, addr); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// giveLead transfers the lead of a shard, unless the other node cannot take it now. The
// callers try again later: other shards need not wait.
func giveLead(sh *Shard, to, addr string) error {
	err := sh.Raft.CanLead(to)
	if err == nil {
		err = sh.Raft.TransferLeadership(to, addr, leaderHintTransferTimeout)
	}
	if err != nil {
		return fmt.Errorf("shard %d: transfer leadership to %q: %w", sh.ID, to, err)
	}
	return nil
}

// hintedShards returns those of some shards, or of all if there are none, that have
// a raft group on this node and a hint to follow.
func (m *Manager) hintedShards(shards []uint32) []*Shard {
	return slices.DeleteFunc(m.Shards(), func(sh *Shard) bool {
		return sh.Raft == nil || !sh.State.Routable() || len(sh.Voters) < 2 || !slices.Contains(sh.Voters, sh.LeaderHint) ||
			len(shards) > 0 && !slices.Contains(shards, sh.ID)
	})
}

func (m *Manager) leaderHintsSatisfied(shards []uint32) bool {
	return !slices.ContainsFunc(m.hintedShards(shards), func(sh *Shard) bool { return leaderOf(sh) != sh.LeaderHint })
}

// gatherLeads brings together the leads of the three shards that take part in a
// handover: only one node that has them all can move the rows. That is the leader of
// shard 0, unless it has no vote in the other two. Each leader hands over its own
// lead, once its replica of shard 0 says that there is a handover to do. A failed
// attempt n makes the next one try another node. gatherLeads returns the three
// shards, if there is a handover to do.
func (m *Manager) gatherLeads(n *int) (moving []uint32) {
	v := m.now.Load()
	source, target := m.movingShards(v)
	if source == nil {
		return nil
	}
	shard0 := v.shards[0]
	mayLead := func(id string) bool {
		return slices.Contains(shard0.Voters, id) && slices.Contains(source.Voters, id) && slices.Contains(target.Voters, id)
	}
	give := func(sh *Shard, to string) {
		if sh.Raft == nil || !sh.Raft.IsLeader() || to == m.cfg.SelfID {
			return
		}
		if err := giveLead(sh, to, leaderHintRaftAddr(v.cat, to)); err != nil {
			*n++
			fmt.Fprintf(m.cfg.LogOutput, "cluster: %v\n", err)
		}
	}
	leader := leaderOf(shard0)
	switch {
	case mayLead(leader):
		give(source, leader)
		give(target, leader)
	case mayLead(leaderOf(source)):
		give(shard0, leaderOf(source))
	default:
		if nodes := slices.DeleteFunc(slices.Clone(source.Voters), func(id string) bool { return !mayLead(id) }); len(nodes) > 0 {
			give(shard0, nodes[*n%len(nodes)])
		}
	}
	return []uint32{0, source.ID, target.ID}
}

// movingShards returns the shards of a handover that is to be done, or that did not
// end: the one that gives rows away, and the new one.
func (m *Manager) movingShards(v *view) (source, target *Shard) {
	for _, sh := range v.shards {
		if sh.State != placement.ShardStateCreating {
			continue
		}
		if sources, err := v.parts(sh.Ranges); err == nil && len(sources) == 1 {
			return sources[0].shard, sh
		}
	}
	if len(v.shards) == 0 || v.shards[0].Storage == nil {
		return nil, nil
	}
	states, err := handoverStates(v.shards[0].Storage)
	if err != nil {
		fmt.Fprintf(m.cfg.LogOutput, "cluster: %v\n", err)
	}
	for _, state := range states {
		switch state.Phase {
		case phasePublishing, phasePublished, phaseCleanup:
			if int(max(state.from, state.to)) < len(v.shards) {
				return v.shards[state.from], v.shards[state.to]
			}
		}
	}
	return nil, nil
}

func leaderOf(sh *Shard) string {
	if sh.Raft == nil {
		return ""
	}
	id, _ := sh.Raft.LeaderInfo()
	return id
}

func leaderHintRaftAddr(cat placement.PlacementCatalog, nodeID string) string {
	return cat.Nodes[nodeID].RaftAddr
}
