package server

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/cluster"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// A materialized view and a global index are tables with rows made from those of a
// base table. With several shards only one node keeps such a derived row, and
// writes it without Raft: the node that the placement names as the leader of the
// row's shard. If it loses them, a refresh or a rebuild makes the rows again (ADR
// 0003 and 0005). The rows of a view with aggregations do go through Raft.

// errNotKeeper means that another node keeps some of the derived rows.
var errNotKeeper = errors.New("another node keeps the derived rows of this shard")

// writeDerived puts and deletes rows of a derived table. For the rows of other
// nodes it calls send, or fails without send, with errNotKeeper.
func (c *core) writeDerived(ctx context.Context, td types.TableDescriptor, ops []pebble.BatchOp, send func(peerID, addr string, ops []*cefaspb.BatchWriteOp) error) error {
	keys := make([]types.Item, len(ops))
	for i, op := range ops {
		keys[i] = batchOpItem(op)
	}
	return c.onKeepers(ctx, td, keys, func(db *pebble.DB, of []int) error {
		if c.manager == nil {
			return db.BatchWriteItemCtx(ctx, td, ops)
		}
		return db.BatchWriteItemLocal(td, pick(ops, of))
	}, func(peerID, addr string, of []int) error {
		if send == nil {
			return errNotKeeper
		}
		return send(peerID, addr, batchOpsToPB(pick(ops, of)))
	})
}

// updateDerived changes the counters of a row of a view with aggregations. send is
// like that of writeDerived.
func (c *core) updateDerived(ctx context.Context, td types.TableDescriptor, key types.Item, actions []pebble.AtomicAction, send func(peerID, addr string) error) error {
	return c.onKeepers(ctx, td, []types.Item{key}, func(db *pebble.DB, _ []int) error {
		_, err := db.AtomicUpdate(td, key, pebble.AtomicOptions{Actions: actions})
		return err
	}, func(peerID, addr string, _ []int) error {
		if send == nil {
			return errNotKeeper
		}
		return send(peerID, addr)
	})
}

// writeView puts and deletes rows of a materialized view.
func (c *core) writeView(ctx context.Context, mv types.MaterializedViewDescriptor, ops []pebble.BatchOp) error {
	return c.writeDerived(ctx, mvSyntheticTableDescriptor(mv), ops, func(peerID, addr string, ops []*cefaspb.BatchWriteOp) error {
		return c.manager.BatchWriteMVToPeer(ctx, peerID, addr, &cefaspb.BatchWriteMVRequest{View: mv.Name, Ops: ops})
	})
}

// addToView adds to the counters of a row of a view with aggregations.
func (c *core) addToView(ctx context.Context, mv types.MaterializedViewDescriptor, key types.Item, actions []pebble.AtomicAction) error {
	return c.updateDerived(ctx, mvSyntheticTableDescriptor(mv), key, actions, func(peerID, addr string) error {
		return c.manager.AtomicUpdateMVToPeer(ctx, peerID, addr, &cefaspb.AtomicUpdateMVRequest{
			View:    mv.Name,
			Key:     itemToPB(key),
			Actions: mvAtomicActionsToPB(actions),
		})
	})
}

// writeGlobalIndex puts and deletes rows of a global index on a table with a given
// partition key.
func (c *core) writeGlobalIndex(ctx context.Context, gi types.GlobalIndexDescriptor, basePK string, ops []pebble.BatchOp) error {
	return c.writeDerived(ctx, giSyntheticTableDescriptor(gi, basePK), ops, func(peerID, addr string, ops []*cefaspb.BatchWriteOp) error {
		return c.manager.BatchWriteGIToPeer(ctx, peerID, addr, &cefaspb.BatchWriteGIRequest{Index: gi.Name, Ops: ops})
	})
}

// rebuildBatch is how many derived rows a rebuild writes at a time.
const rebuildBatch = 256

// deriveAll writes the derived row of every row of a base table, except when derive
// returns nil, and returns how many it wrote.
func (c *core) deriveAll(ctx context.Context, base string, derive func(types.Item) types.Item, write func([]pebble.BatchOp) error) (rows int64, err error) {
	var ops []pebble.BatchOp
	flush := func() error {
		if err := write(ops); err != nil {
			return err
		}
		rows += int64(len(ops))
		ops = nil
		return nil
	}
	err = c.scanTable(ctx, base, func(item types.Item) (bool, error) {
		if row := derive(item); row != nil {
			ops = append(ops, pebble.BatchOp{Op: pebble.BatchOpPut, Item: row})
		}
		if len(ops) == rebuildBatch {
			return true, flush()
		}
		return true, ctx.Err()
	})
	if err == nil {
		err = flush()
	}
	return rows, err
}

// onKeepers runs here for the rows that this node keeps, by their positions in
// keys, and there for those of each other node. Both are like the functions of
// core.on.
func (c *core) onKeepers(ctx context.Context, td types.TableDescriptor, keys []types.Item, here func(db *pebble.DB, of []int) error, there func(peerID, addr string, of []int) error) error {
	pks := make([][]byte, len(keys))
	for i, key := range keys {
		pk, err := pkBytesFromItem(key, td.KeySchema)
		if err != nil {
			return err
		}
		pks[i] = pk
	}
	if c.manager == nil {
		return c.onEach(ctx, pks, here)
	}
	return c.manager.RouteEach(ctx, pks, func(sh *cluster.Shard, of []int) error {
		peerID, addr, isSelf, err := c.manager.LeaderEndpoint(sh)
		if err != nil {
			return err
		}
		if !isSelf {
			return there(peerID, addr, of)
		}
		if err := c.manager.Local(sh); err != nil {
			return err
		}
		return here(sh.Storage, of)
	})
}

// derivedErr is the answer to the node that sent derived rows. ABORTED tells it to
// route them again; repeating the rows that were written does no harm.
func derivedErr(kind, name string, err error) error {
	code := codes.Internal
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errNotKeeper), cluster.Moving(err):
		code = codes.Aborted
	case errors.Is(err, cluster.ErrNoLocalReplica):
		code = codes.Unavailable
	}
	return status.Errorf(code, "%s %s: %v", kind, name, err)
}

func batchOpsToPB(ops []pebble.BatchOp) []*cefaspb.BatchWriteOp {
	out := make([]*cefaspb.BatchWriteOp, len(ops))
	for i, op := range ops {
		if op.Op == pebble.BatchOpDelete {
			out[i] = &cefaspb.BatchWriteOp{Kind: cefaspb.BatchWriteOp_KIND_DELETE, Key: itemToPB(op.Key)}
		} else {
			out[i] = &cefaspb.BatchWriteOp{Kind: cefaspb.BatchWriteOp_KIND_PUT, Item: itemToPB(op.Item)}
		}
	}
	return out
}

func pbToBatchOps(in []*cefaspb.BatchWriteOp) ([]pebble.BatchOp, error) {
	out := make([]pebble.BatchOp, len(in))
	for i, raw := range in {
		var err error
		switch raw.GetKind() {
		case cefaspb.BatchWriteOp_KIND_PUT:
			out[i].Op = pebble.BatchOpPut
			out[i].Item, err = pbToItem(raw.GetItem())
		case cefaspb.BatchWriteOp_KIND_DELETE:
			out[i].Op = pebble.BatchOpDelete
			out[i].Key, err = pbToItem(raw.GetKey())
		default:
			err = errors.New("unknown kind")
		}
		if err != nil {
			return nil, fmt.Errorf("op %d: %w", i, err)
		}
	}
	return out, nil
}
