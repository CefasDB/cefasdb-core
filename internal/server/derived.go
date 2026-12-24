package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/placement"
	craft "github.com/CefasDb/cefasdb/internal/replication"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/tracing"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// Materialized views and global indexes are derived tables: every write of a base row
// changes them (see the pebble package). A rebuild writes all their rows again: after the
// creation, since the base table may have rows, and whenever somebody asks for it.

// RefreshMaterializedView rebuilds a view, whatever its refresh policy.
func (s *GRPCServer) RefreshMaterializedView(ctx context.Context, req *cefaspb.RefreshMaterializedViewRequest) (*cefaspb.RefreshMaterializedViewResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "RefreshMaterializedView")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableCreate); err != nil {
		return nil, err
	}
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name required")
	}
	if _, err := s.cat.DescribeView(req.GetName()); err != nil {
		return nil, mapStorageErr(err)
	}
	rows, err := s.rebuild(ctx, req.GetName())
	if err != nil {
		return nil, mapWriteMutationErr(err)
	}
	return &cefaspb.RefreshMaterializedViewResponse{RowsIndexed: rows}, nil
}

// RebuildGlobalIndex rebuilds a global index.
func (s *GRPCServer) RebuildGlobalIndex(ctx context.Context, req *cefaspb.RebuildGlobalIndexRequest) (*cefaspb.RebuildGlobalIndexResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "RebuildGlobalIndex")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableCreate); err != nil {
		return nil, err
	}
	if _, err := s.cat.DescribeGlobalIndex(req.GetName()); err != nil {
		return nil, mapStorageErr(err)
	}
	rows, err := s.rebuild(ctx, req.GetName())
	if err != nil {
		return nil, mapWriteMutationErr(err)
	}
	return &cefaspb.RebuildGlobalIndexResponse{RowsIndexed: rows}, nil
}

// rebuilds lets one rebuild of a derived table run at a time.
type rebuilds struct {
	mu      sync.Mutex
	running map[string]*rebuilding
}

type rebuilding struct {
	done       chan struct{}
	generation uint64
	rows       int64
	err        error
}

// do runs a rebuild, or waits for one that does the job as well: one that began after this
// call, or any of this generation if the table has followed the writes since.
func (r *rebuilds) do(ctx context.Context, t *derived.Table, run func() (generation uint64, rows int64, err error)) (rows int64, err error) {
	joins := t.Live
	r.mu.Lock()
	for other := r.running[t.Name]; other != nil; other = r.running[t.Name] {
		r.mu.Unlock()
		select {
		case <-other.done:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
		if joins && other.err == nil && other.generation >= t.Generation {
			return other.rows, nil
		}
		joins = true
		r.mu.Lock()
	}
	now := &rebuilding{done: make(chan struct{})}
	if r.running == nil {
		r.running = map[string]*rebuilding{}
	}
	r.running[t.Name] = now
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.running, t.Name)
		r.mu.Unlock()
		close(now.done)
	}()
	now.generation, now.rows, now.err = run()
	return now.rows, now.err
}

// rebuild writes every row of a derived table again, and returns how many rows of the base
// table give one.
func (s *GRPCServer) rebuild(ctx context.Context, name string) (rows int64, err error) {
	for {
		t, ok := s.cat.DerivedTable(name)
		if !ok {
			return 0, types.ErrTableNotFound // the base table is gone
		}
		rows, err = s.rebuilds.do(ctx, t, func() (uint64, int64, error) { return s.runRebuild(ctx, name) })
		if !errors.Is(err, errLaterRebuild) {
			return rows, err
		}
	}
}

// errLaterRebuild is that of a rebuild that did not end because another one began: that of a
// new leader of shard 0, or one after a pause.
var errLaterRebuild = errors.New("a later rebuild began")

func (s *GRPCServer) runRebuild(ctx context.Context, name string) (generation uint64, rows int64, err error) {
	if but, err := s.upgraded(ctx); err != nil {
		return 0, 0, err
	} else if but != "" {
		return 0, 0, status.Errorf(codes.FailedPrecondition, "%s: the writes there would not change %s", but, name)
	}
	unlock := s.lockTables()
	t, err := s.cat.StartRebuild(name)
	unlock()
	if err != nil {
		return 0, 0, err
	}
	built, err := s.skipLog(t)
	if err == nil {
		rows, err = s.changeParts(ctx, cefaspb.ChangePartRequest_CHANGE_BUILD, name, t.Generation)
	}
	complete := t.Complete
	if err == nil && complete == 0 {
		complete, err = s.noteComplete(ctx, name)
	}
	if status.Code(err) == codes.FailedPrecondition && ctx.Err() == nil {
		later := func() bool {
			now, ok := s.cat.DerivedTable(name)
			return !ok || now.Generation > t.Generation
		}
		if s.once(ctx, later) == nil {
			return 0, 0, errLaterRebuild
		}
	}
	if ended := s.cat.EndRebuild(t, complete, err); err == nil {
		err = ended
	}
	if err == nil {
		err = built()
	}
	return t.Generation, rows, err
}

// noteComplete puts a new time of the catalog in the log of every shard, behind the rows of
// a derived table: see types.Derivation. It returns 0 if no shard has a log.
func (s *GRPCServer) noteComplete(ctx context.Context, name string) (clock uint64, err error) {
	if s.manager == nil {
		return 0, nil
	}
	if shard0, ok := s.manager.Shard(0); !ok || shard0.Raft == nil {
		return 0, nil
	}
	if clock, err = s.cat.Tick(); err == nil {
		_, err = s.changeParts(ctx, cefaspb.ChangePartRequest_CHANGE_NOTE, name, clock)
	}
	return clock, err
}

// buildNew fills a view or an index that was just created or resumed, if the writes of the
// base table are to keep it complete from now on. After some attempts, or if another node
// leads shard 0 by then, the scheduler goes on.
func (s *GRPCServer) buildNew(name string) {
	if t, ok := s.cat.DerivedTable(name); !ok || !t.Live {
		return
	}
	s.db.Go(func(ctx context.Context) {
		for range 5 {
			if _, err := s.rebuild(ctx, name); err == nil || errors.Is(err, types.ErrTableNotFound) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	})
}

// changeParts does for every shard what follows from a change of the catalog. It ends with
// the first error.
func (c *core) changeParts(ctx context.Context, change cefaspb.ChangePartRequest_Change, table string, clock uint64) (rows int64, err error) {
	var sum atomic.Int64
	err = c.eachPart(ctx, change, table, clock, func(n int64, err error) error {
		if err == nil {
			sum.Add(n)
		}
		return err
	})
	return sum.Load(), err
}

// tellParts is changeParts for what a shard can do whatever happens to the others: it
// returns the errors of all.
func (c *core) tellParts(ctx context.Context, change cefaspb.ChangePartRequest_Change, table string, clock uint64) error {
	var mu sync.Mutex
	var failed []error
	err := c.eachPart(ctx, change, table, clock, func(_ int64, err error) error {
		if err == nil || cluster.Moving(err) {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		failed = append(failed, err)
		return nil
	})
	return errors.Join(append(failed, err)...)
}

func (c *core) eachPart(ctx context.Context, change cefaspb.ChangePartRequest_Change, table string, clock uint64, done func(rows int64, err error) error) error {
	req := func(shard uint32) *cefaspb.ChangePartRequest {
		return &cefaspb.ChangePartRequest{ShardId: shard, Change: change, Table: table, Clock: clock}
	}
	if c.manager == nil {
		return done(c.changeHere(ctx, c.db, nil, req(0)))
	}
	return c.manager.EachPart(ctx, true, func(ctx context.Context, sh *cluster.Shard, part pebble.Part) error {
		return done(c.changePart(ctx, sh, part, req(sh.ID)))
	})
}

// leaderWait is how long a change waits for a shard to have a leader.
const leaderWait = 10 * time.Second

// patience is that of a change with a shard that has no leader.
type patience struct {
	until time.Time
	long  int // how many attempts took long
}

// lasts reports whether to try again after an attempt that found no leader, or lost it. One
// that took long was probably a rebuild, which the next leader can begin again. But it can
// also have waited for a node that does not answer.
func (p *patience) lasts(began, now time.Time) bool {
	if p.until.IsZero() || p.long < 5 && now.Sub(began) > leaderWait {
		p.until = now.Add(leaderWait)
		p.long++
	}
	return now.Before(p.until)
}

// changePart does a change on the leader of a shard.
func (c *core) changePart(ctx context.Context, sh *cluster.Shard, part pebble.Part, req *cefaspb.ChangePartRequest) (rows int64, err error) {
	var wait patience
	for {
		began := time.Now()
		err = pebble.ErrNotLeader
		if sh.HasReplica() {
			rows, err = c.changeHere(ctx, sh.Storage, &part, req)
		}
		if leaderChanged(err) {
			err = c.manager.AskPeer(ctx, sh, part, func(ctx context.Context, peer cefaspb.ReplicaClient, begins func() error) (bool, error) {
				_ = begins() // a rebuild takes long
				resp, err := peer.ChangePart(ctx, req)
				rows = resp.GetRows()
				return false, err
			})
		}
		if status.Code(err) != codes.Unavailable && !errors.Is(err, pebble.ErrCatalogBehind) {
			return rows, err
		}
		if !wait.lasts(began, time.Now()) {
			return 0, err
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// leaderChanged reports whether a write or a strong read failed because this node does not
// lead the shard, or no longer.
func leaderChanged(err error) bool {
	return errors.Is(err, pebble.ErrNotLeader) || errors.Is(err, craft.ErrNotLeader)
}

// ChangePart is the peer side of changePart.
func (s *GRPCServer) ChangePart(ctx context.Context, req *cefaspb.ChangePartRequest) (*cefaspb.ChangePartResponse, error) {
	if req.GetChange() == cefaspb.ChangePartRequest_CHANGE_UNSPECIFIED {
		noted, err := s.knows(ctx, req.GetClock())
		return &cefaspb.ChangePartResponse{Noted: noted}, partErr(err)
	}
	sh, part, err := s.askedPart(ctx, req.GetShardId())
	if err != nil {
		return nil, err
	}
	rows, err := s.changeHere(ctx, sh.Storage, part, req)
	if err != nil {
		return nil, partErr(err)
	}
	return &cefaspb.ChangePartResponse{Rows: rows}, nil
}

// changeHere does a change if this node leads the shard.
func (c *core) changeHere(ctx context.Context, db *pebble.DB, part *pebble.Part, req *cefaspb.ChangePartRequest) (rows int64, err error) {
	if err := db.ReadBarrierCtx(ctx, barrierTimeout); err != nil {
		return 0, err
	}
	switch name := req.GetTable(); req.GetChange() {
	case cefaspb.ChangePartRequest_CHANGE_BUILD:
		var t *derived.Table
		err := c.once(ctx, func() bool {
			t, _ = c.cat.DerivedTable(name)
			return t != nil && t.Generation >= req.GetClock()
		})
		if err != nil {
			return 0, err
		}
		if t.Generation > req.GetClock() {
			return 0, status.Errorf(codes.FailedPrecondition, "%s: %v", t, errLaterRebuild)
		}
		return partOf(db, part).BuildDerived(ctx, t)
	case cefaspb.ChangePartRequest_CHANGE_FORGET:
		if err := c.catalogReaches(ctx, req.GetClock()); err != nil {
			return 0, err
		}
		before := req.GetClock()
		if t, ok := c.cat.DerivedTable(name); ok {
			before = min(before, t.Created)
		}
		return 0, db.ForgetDerived(ctx, name, before)
	case cefaspb.ChangePartRequest_CHANGE_CLEAR:
		if err := c.catalogReaches(ctx, req.GetClock()); err != nil {
			return 0, err
		}
		return 0, partOf(db, part).ClearDropped(name, func() bool { return c.cat.InUse(name) })
	case cefaspb.ChangePartRequest_CHANGE_NOTE:
		if err := c.catalogReaches(ctx, req.GetClock()); err != nil {
			return 0, err
		}
		return 0, partOf(db, part).NoteCatalog()
	}
	return 0, status.Errorf(codes.Unimplemented, "change %v", req.GetChange())
}

// catalogTimeout bounds how long a change waits for a catalog. In practice all nodes have
// the same well within a second.
const catalogTimeout = 5 * time.Second

func (c *core) catalogReaches(ctx context.Context, clock uint64) error {
	return c.once(ctx, func() bool { return c.cat.Clock() >= clock })
}

// once waits until the catalog of this node has what a change needs: it can be behind.
func (c *core) once(ctx context.Context, known func() bool) error {
	for until := time.Now().Add(catalogTimeout); !known(); {
		if time.Now().After(until) {
			return pebble.ErrCatalogBehind
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}

// Nodes of an older version send the rows of views and global indexes to one node that
// keeps them. This version does not use such rows, but the writes of those nodes must not
// fail.

func (s *GRPCServer) BatchWriteMV(context.Context, *cefaspb.BatchWriteMVRequest) (*cefaspb.BatchWriteMVResponse, error) {
	return &cefaspb.BatchWriteMVResponse{}, nil
}

func (s *GRPCServer) AtomicUpdateMV(context.Context, *cefaspb.AtomicUpdateMVRequest) (*cefaspb.AtomicUpdateMVResponse, error) {
	return &cefaspb.AtomicUpdateMVResponse{}, nil
}

func (s *GRPCServer) BatchWriteGI(context.Context, *cefaspb.BatchWriteGIRequest) (*cefaspb.BatchWriteGIResponse, error) {
	return &cefaspb.BatchWriteGIResponse{}, nil
}

// view returns the materialized view with a name, if there is one.
func (c *core) view(name string) (*derived.Table, bool) {
	t, ok := c.cat.DerivedTable(name)
	return t, ok && !t.Index
}

// derivedTable returns a view or a global index with rows to read.
func (c *core) derivedTable(name string) (*derived.Table, error) {
	t, ok := c.cat.DerivedTable(name)
	if !ok {
		return nil, types.ErrTableNotFound
	}
	if t.Created == 0 {
		return nil, fmt.Errorf("%s: %w", t, types.ErrNotBuilt)
	}
	return t, nil
}

// visitView visits the rows of a view with a partition key and a sort key in a range, in
// the order of the sort key, or those of a global index with a value of the indexed column.
// limit, if not 0, is about how many rows visit takes.
func (c *core) visitView(ctx context.Context, t *derived.Table, pk types.AttributeValue, r pebble.KeyRange, limit int, strong bool, visit func(item types.Item, row []byte) (more bool, err error)) error {
	lower, upper, err := t.Bounds(pk, r)
	if err != nil {
		return err
	}
	return c.visitDerived(ctx, t, types.Item{t.Keys.PK: pk}, ordered{lower: lower, upper: upper, desc: r.Desc}, limit, strong, func(_ []byte, row storage.Derived) (bool, error) {
		item, err := storage.DecodeItem(row.Row)
		if err != nil || !t.Within(item, r) {
			return err == nil, err
		}
		return visit(item, row.Row)
	})
}

// viewItem returns the row of a view with a key.
func (c *core) viewItem(ctx context.Context, t *derived.Table, key types.Item, strong bool) (item types.Item, err error) {
	lower, upper, err := t.Row(key)
	if err != nil {
		return nil, err
	}
	err = c.visitDerived(ctx, t, key, ordered{lower: lower, upper: upper}, 1, strong, func(_ []byte, row storage.Derived) (bool, error) {
		item, err = storage.DecodeItem(row.Row)
		return false, err
	})
	if err == nil && item == nil {
		err = types.ErrItemNotFound
	}
	return item, err
}

// visitDerived visits the rows of a view or a global index. key has the key attributes that
// all of them have.
func (c *core) visitDerived(ctx context.Context, t *derived.Table, key types.Item, q ordered, limit int, strong bool, visit partVisitor) error {
	if t.Created == 0 {
		return fmt.Errorf("%s: %w", t, types.ErrNotBuilt)
	}
	q.table = t
	if base, ok := t.BasePK(key); ok { // one shard has them all
		pk, err := storage.AttrCanonicalBytes(base)
		if err != nil {
			return err
		}
		token := storage.TokenForPK(pk)
		q.within = placement.TokenRange{Start: token, End: token + 1}
	}
	return c.visitInOrder(ctx, q, limit, strong, visit)
}
