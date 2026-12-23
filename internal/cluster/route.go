package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
)

// A split or a range move takes partitions from one shard to another while
// requests go on, and a node may route by an old placement meanwhile. The stores
// notice: each one knows which partitions it has (see pebble.Ownership), and an
// operation on another one has no effect and fails. So Route and EachPart route
// again what failed that way, by the placement that the store gave with its answer.

// defaultRouteWait is how long an operation waits for the partitions that are on
// the way to another shard, or for a replica that does not have them yet.
const defaultRouteWait = 10 * time.Second

// ErrReplicaBehind means that a replica does not have yet the rows that its shard
// took over from another one.
var ErrReplicaBehind = errors.New("cluster: the replica of the shard does not have its rows yet")

// Moving reports whether an operation failed only because its partitions are
// moving, or because a replica is still loading them. It had no effect, and will
// succeed if the client tries again later.
func Moving(err error) bool {
	return errors.Is(err, pebble.ErrNotOwner) || errors.Is(err, pebble.ErrRangeBusy) ||
		errors.Is(err, pebble.ErrLoading) || errors.Is(err, ErrReplicaBehind)
}

// Route runs do on the shard that has a partition, which must have a replica on
// this node. It runs do again if that fails with an error that Moving accepts, so
// do must have no effect then.
func (m *Manager) Route(ctx context.Context, pk []byte, do func(*Shard) error) error {
	token := storage.TokenForPK(pk)
	var r rerouting
	for {
		v := m.now.Load()
		sh, err := v.owner(token)
		if err == nil {
			err = m.Local(sh)
		}
		if err == nil {
			err = do(sh)
		}
		if !Moving(err) {
			return err
		}
		if err := r.wait(ctx, m, v, err); err != nil {
			return err
		}
	}
}

// RouteEach runs do for each shard that has some of the partitions, at the same
// time, with the positions of those in pks. Each of these calls is like the one of
// Route, but the shard may have no replica on this node: see Local. It returns the
// error of one of them, after all have ended.
func (m *Manager) RouteEach(ctx context.Context, pks [][]byte, do func(sh *Shard, of []int) error) error {
	todo := make([]int, len(pks))
	for i := range todo {
		todo[i] = i
	}
	var r rerouting
	for {
		v := m.now.Load()
		groups := make(map[*Shard][]int)
		for _, i := range todo {
			sh, err := v.owner(storage.TokenForPK(pks[i]))
			if err != nil {
				return err
			}
			groups[sh] = append(groups[sh], i)
		}
		var mu sync.Mutex
		var moving, failed error
		todo = nil
		each(groups, func(sh *Shard, of []int) {
			err := do(sh, of)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case Moving(err):
				moving, todo = err, append(todo, of...)
			case err != nil:
				failed = err
			}
		})
		if failed != nil || moving == nil {
			return failed
		}
		slices.Sort(todo)
		if err := r.wait(ctx, m, v, moving); err != nil {
			return err
		}
	}
}

func each(groups map[*Shard][]int, do func(*Shard, []int)) {
	if len(groups) == 1 {
		for sh, of := range groups {
			do(sh, of)
		}
		return
	}
	var wg sync.WaitGroup
	for sh, of := range groups {
		wg.Go(func() { do(sh, of) })
	}
	wg.Wait()
}

// EachPart runs do for parts of the cluster that together have every partition
// once, one after the other or at the same time. It takes the partitions of a part
// again if do fails with an error that Moving accepts, so do must not have used any
// row then. The shard may have no replica on this node: see ScanPeer.
func (m *Manager) EachPart(ctx context.Context, parallel bool, do func(ctx context.Context, sh *Shard, part pebble.Part) error) error {
	return m.EachPartOf(ctx, placement.TokenRange{}, parallel, do)
}

// EachPartOf is EachPart for the partitions in a token range. Shards that share the
// tokens by number all take part.
func (m *Manager) EachPartOf(ctx context.Context, rng placement.TokenRange, parallel bool, do func(ctx context.Context, sh *Shard, part pebble.Part) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	todo := []placement.TokenRange{rng}
	var r rerouting
	for {
		v := m.now.Load()
		parts, err := v.parts(todo)
		if err != nil {
			return err
		}
		var mu sync.Mutex
		var moving, failed error
		todo = nil
		run := func(p part) {
			err := m.readPart(ctx, v, p, do)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case Moving(err) && p.Owns == nil: // readPart has waited for the others
				moving, todo = err, append(todo, p.Ranges...)
			case err != nil && failed == nil:
				failed = err
				cancel()
			}
		}
		if parallel && len(parts) > 1 {
			var wg sync.WaitGroup
			for _, p := range parts {
				wg.Go(func() { run(p) })
			}
			wg.Wait()
		} else {
			for _, p := range parts {
				if run(p); failed != nil {
					break
				}
			}
		}
		if failed != nil || moving == nil {
			return failed
		}
		if err := r.wait(ctx, m, v, moving); err != nil {
			return err
		}
	}
}

func (m *Manager) readPart(ctx context.Context, v *view, p part, do func(context.Context, *Shard, pebble.Part) error) error {
	var r rerouting
	for {
		err := p.shard.ready()
		if err == nil {
			err = do(ctx, p.shard, p.Part)
		}
		if p.Owns == nil || !Moving(err) {
			return err
		}
		// Shards that share the tokens by number never give one away.
		if err := r.wait(ctx, m, v, err); err != nil {
			return err
		}
	}
}

// rerouting is the wait of an operation for its partitions.
type rerouting struct {
	until time.Time
	pause time.Duration
}

// wait returns nil when the operation, which failed with cause under v, may
// succeed now.
func (r *rerouting) wait(ctx context.Context, m *Manager, v *view, cause error) error {
	if r.until.IsZero() {
		r.until, r.pause = time.Now().Add(m.routeWait), 2*time.Millisecond
	}
	var moved *pebble.NotOwnerError
	if errors.As(cause, &moved) {
		if err := m.follow(moved.Ownership.Placement); err != nil {
			return errors.Join(cause, err)
		}
	}
	left := time.Until(r.until)
	if left <= 0 {
		return cause
	}
	if m.now.Load() != v {
		return ctx.Err()
	}
	var ended <-chan struct{}
	var busy *pebble.RangeBusyError
	if errors.As(cause, &busy) {
		ended = busy.Done
	} else {
		left = min(left, r.pause)
		r.pause = min(2*r.pause, 100*time.Millisecond)
	}
	timer := time.NewTimer(left)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ended:
	case <-timer.C:
	}
	return nil
}

// owner returns the shard that has a partition.
func (v *view) owner(token uint64) (*Shard, error) {
	id, err := v.router.ShardForUint64(token)
	if err != nil {
		return nil, err
	}
	return v.routable(id)
}

func (v *view) routable(id uint32) (*Shard, error) {
	if int(id) >= len(v.shards) {
		return nil, fmt.Errorf("cluster: routed to missing shard %d", id)
	}
	if sh := v.shards[id]; sh.State.Routable() {
		return sh, nil
	}
	return nil, fmt.Errorf("cluster: routed to non-routable shard %d state=%s", id, v.shards[id].State)
}

// A part is what one shard has of some token ranges.
type part struct {
	shard *Shard
	pebble.Part
}

// parts returns the parts that together have the partitions in some ranges once.
func (v *view) parts(ranges []placement.TokenRange) ([]part, error) {
	var out []part
	for i := range v.shards {
		id := uint32(i)
		if v.cat.Strategy != placement.PlacementStrategyTokenRange {
			sh, err := v.routable(id)
			if err != nil {
				return nil, err
			}
			out = append(out, part{sh, pebble.Part{Owns: func(token uint64) bool {
				owner, err := v.router.ShardForUint64(token)
				return err == nil && owner == id
			}}})
			continue
		}
		// The routable shards cover the whole token space (see
		// placement.ValidatePlacement). Another one is being filled, or is retired.
		sh := v.shards[i]
		if !sh.State.Routable() {
			continue
		}
		if both := placement.IntersectTokenRanges(sh.Ranges, ranges); len(both) > 0 {
			out = append(out, part{sh, pebble.Part{Ranges: both}})
		}
	}
	return out, nil
}

// Local returns an error if this node cannot use its replica of a shard, or has none.
func (m *Manager) Local(sh *Shard) error {
	if !sh.HasReplica() {
		return &NoLocalReplicaError{NodeID: m.cfg.SelfID, ShardID: sh.ID, Voters: sh.Voters, NonVoters: sh.NonVoters}
	}
	return sh.ready()
}
