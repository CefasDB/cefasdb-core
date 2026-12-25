package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/core/index"
	"github.com/CefasDb/cefasdb/internal/plugin/pkid"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/plugin"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// A plugin keeps an index, such as one of vectors, in memory. Each store has an index of
// its own rows, which follows what the store commits, whoever wrote it. A query asks one
// replica of each shard and merges the answers.

// pluginIndexOf is an index of a table, as the catalog describes it.
type pluginIndexOf struct {
	server *GRPCServer
	stored index.Descriptor
	build  index.Descriptor // as the plugin gets it, but for the name
	table  types.TableDescriptor
	plugin plugin.IndexPlugin
	isNew  atomic.Bool // the catalog does not have it yet
}

func (s *GRPCServer) pluginIndexOf(stored index.Descriptor) (*pluginIndexOf, error) {
	td, err := s.cat.Describe(stored.Table)
	if err != nil {
		return nil, mapStorageErr(err)
	}
	stored.KeySchema = td.KeySchema // the plugin tells rows apart by it
	_, build, err := normalizePluginIndexDescriptor(stored, td)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	raw, ok := s.pluginRegistry().Lookup(build.PluginName)
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "plugin %q not registered on this node", build.PluginName)
	}
	p, ok := raw.(plugin.IndexPlugin)
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "plugin %q is not an IndexPlugin", build.PluginName)
	}
	return &pluginIndexOf{server: s, stored: stored, build: build, table: td, plugin: p}, nil
}

// pluginIndex is what the plugin keeps of the rows of one store.
type pluginIndex struct {
	*pluginIndexOf
	desc index.Descriptor

	mu      sync.RWMutex // a query holds it shared
	closed  bool
	rows    int64 // that the plugin took in the last reset
	refused error // why it did not take all of them
}

var pluginIndexes atomic.Uint64 // that this process has made

func (x *pluginIndexOf) open() (pebble.RowIndex, error) {
	desc := x.build
	desc.Name = fmt.Sprintf("%s@%d", desc.Name, pluginIndexes.Add(1)) // the stores of a process share the plugin
	return &pluginIndex{pluginIndexOf: x, desc: desc}, nil
}

func noRows(func(types.Item) bool) {}

// Reset implements pebble.RowIndex.
func (x *pluginIndex) Reset(rows iter.Seq[types.Item]) error {
	var taken int64
	refused := x.plugin.Build(x.desc, func(yield func(types.Item) bool) {
		for row := range rows {
			if !yield(row) {
				return
			}
			taken++
		}
	})
	if refused != nil {
		// A row that the plugin does not take must not keep the others out.
		if err := x.plugin.Build(x.desc, noRows); err != nil {
			return fmt.Errorf("plugin build: %w", err)
		}
		taken = 0
		for row := range rows {
			if x.plugin.Update(x.desc, nil, row) == nil {
				taken++
			}
		}
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.rows, x.refused = taken, refused
	return nil
}

func (x *pluginIndex) taken() (rows int64, refused error) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	return x.rows, x.refused
}

// Change implements pebble.RowIndex. The index is without a row that the plugin does not
// take, as the row is already stored.
func (x *pluginIndex) Change(before, after types.Item) {
	op, started := "update", time.Now()
	var err error
	if after == nil {
		op, err = "delete", x.plugin.Delete(x.desc, before)
	} else if err = x.plugin.Update(x.desc, before, after); err != nil && before != nil {
		err = x.plugin.Update(x.desc, nil, after) // it may be the old row that it does not take
	}
	if m := x.server.metrics; m != nil {
		outcome := "ok"
		if err != nil {
			outcome = "err"
		}
		m.Observe("plugin_index_"+op, x.stored.Table, outcome, time.Since(started).Seconds())
	}
}

// Wanted implements pebble.RowIndex.
func (x *pluginIndex) Wanted() bool {
	_, ok, err := x.server.db.GetPluginIndexDescriptor(x.stored.Table, x.stored.Name)
	return ok || err != nil || x.isNew.Load()
}

// Close implements pebble.RowIndex.
func (x *pluginIndex) Close() {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.closed = true
	if p, ok := x.plugin.(plugin.IndexDropper); ok {
		p.Drop(x.desc)
	} else {
		_ = x.plugin.Build(x.desc, noRows)
	}
}

// pluginQuery asks an index for rows.
type pluginQuery struct {
	binds map[string]types.AttributeValue
	limit int                   // how many rows, 0 for all
	first int                   // how many the plugin has to find at first, 0 for all
	keep  func(types.Item) bool // which of them count, nil for all
}

// enough asks for more and more rows, until there are enough that pass or no others.
func (q pluginQuery) enough(pass func(types.Item) bool, ask func(n int, visit func(plugin.Candidate) (more bool)) error) (found []plugin.Candidate, err error) {
	for n := q.first; ; n *= 4 {
		asked := 0
		found = nil
		err := ask(n, func(c plugin.Candidate) bool {
			asked++
			if pass(c.Key) && (q.keep == nil || q.keep(c.Key)) {
				found = append(found, c)
			}
			return q.limit == 0 || len(found) < q.limit
		})
		if err != nil || n == 0 || asked < n || q.limit > 0 && len(found) == q.limit {
			return found, err
		}
	}
}

func (x *pluginIndex) find(ctx context.Context, q pluginQuery, readable func(types.Item) bool) ([]plugin.Candidate, error) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	if x.closed {
		return nil, nil
	}
	return q.enough(readable, func(n int, visit func(plugin.Candidate) bool) error {
		set, err := x.plugin.Query(x.desc, plugin.IndexQuery{Binds: q.binds, Limit: n})
		if err != nil {
			return status.Errorf(codes.Internal, "plugin query: %v", err)
		}
		defer set.Close()
		for c, ok := set.Next(); ok && visit(c); c, ok = set.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		return set.Err()
	})
}

// query returns what the index of one store finds.
func (x *pluginIndexOf) query(ctx context.Context, r pebble.PartReader, q pluginQuery) (found []plugin.Candidate, err error) {
	err = r.QueryIndex(ctx, x.table.KeySchema, x.stored, x.open, func(ix pebble.RowIndex, readable func(types.Item) bool) error {
		some, err := ix.(*pluginIndex).find(ctx, q, readable)
		found = some
		return err
	})
	return found, err
}

// queryPeer is query for a part of a shard that has no replica on this node.
func (x *pluginIndexOf) queryPeer(ctx context.Context, sh *cluster.Shard, part pebble.Part, q pluginQuery) ([]plugin.Candidate, error) {
	req := &cefaspb.QueryIndexRequest{
		Table: x.stored.Table, IndexName: x.stored.Name, ShardId: &sh.ID, Binds: make(map[string]*cefaspb.AttributeValue, len(q.binds)),
	}
	for name, v := range q.binds {
		req.Binds[name] = attrToPB(v)
	}
	found, err := q.enough(func(row types.Item) bool {
		// A peer of an older version sends the rows of all its shards.
		pk, err := storage.AttrCanonicalBytes(row[x.table.KeySchema.PK])
		return err == nil && part.Has(storage.TokenForPK(pk))
	}, func(n int, visit func(plugin.Candidate) bool) error {
		req.Limit = int32(min(n, math.MaxInt32))
		var got []plugin.Candidate
		err := x.server.manager.AskPeer(ctx, sh, part, func(ctx context.Context, peer cefaspb.ReplicaClient, begins func() error) (final bool, err error) {
			_ = begins() // the first query fills the index
			got = nil
			stream, err := peer.QueryIndex(ctx, req)
			if err != nil {
				return false, err
			}
			for {
				c, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					return true, nil
				}
				if err != nil {
					return false, err
				}
				row, err := pbToItem(c.GetKey())
				if err != nil {
					return true, err
				}
				got = append(got, plugin.Candidate{Key: row, Score: c.GetScore()})
			}
		})
		if err != nil {
			return err
		}
		for _, c := range got {
			if !visit(c) {
				break
			}
		}
		return nil
	})
	if err != nil && !cluster.Moving(err) && ctx.Err() == nil {
		err = status.Error(codes.Unavailable, err.Error())
	}
	return found, err
}

// queryPluginIndex returns what an index finds in all shards, the best first.
func (s *GRPCServer) queryPluginIndex(ctx context.Context, x *pluginIndexOf, q pluginQuery) (found []plugin.Candidate, err error) {
	if s.manager == nil {
		found, err = x.query(ctx, s.db.Owned(), q)
		return x.best(found, q.limit), mapWriteMutationErr(err)
	}
	var mu sync.Mutex
	err = s.manager.EachPart(ctx, true, func(ctx context.Context, sh *cluster.Shard, part pebble.Part) error {
		var some []plugin.Candidate
		var err error
		if sh.HasReplica() {
			some, err = x.query(ctx, sh.Storage.Part(part), q)
		} else {
			some, err = x.queryPeer(ctx, sh, part, q)
		}
		if err != nil {
			return err // the rows come again with the next try
		}
		mu.Lock()
		defer mu.Unlock()
		found = append(found, some...)
		return nil
	})
	return x.best(found, q.limit), mapWriteMutationErr(err)
}

// best sorts candidates like the plugins do, and leaves out those over the limit.
func (x *pluginIndexOf) best(found []plugin.Candidate, limit int) []plugin.Candidate {
	type ranked struct {
		plugin.Candidate
		id string
	}
	all := make([]ranked, len(found))
	for i, c := range found {
		id, _ := pkid.Of(c.Key, x.table.KeySchema)
		all[i] = ranked{c, id}
	}
	slices.SortFunc(all, func(a, b ranked) int { return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(a.id, b.id)) })
	if limit > 0 && len(all) > limit {
		all = all[:limit]
	}
	out := make([]plugin.Candidate, len(all))
	for i, r := range all {
		out[i] = r.Candidate
	}
	return out
}

// onEachStore runs do on the index of every shard that has a replica on this node.
func (x *pluginIndexOf) onEachStore(ctx context.Context, do func(*pluginIndex) error) error {
	g, ctx := errgroup.WithContext(ctx)
	for _, db := range x.server.allStores() {
		g.Go(func() error {
			return db.Owned().QueryIndex(ctx, x.table.KeySchema, x.stored, x.open, func(ix pebble.RowIndex, _ func(types.Item) bool) error {
				return do(ix.(*pluginIndex))
			})
		})
	}
	return g.Wait()
}

// dropPluginIndexes ends the indexes of a table on this node. The others do so themselves
// once the catalog is without them (see Wanted).
func (c *core) dropPluginIndexes(which func(index.Descriptor) bool) {
	for _, db := range c.allStores() {
		db.DropIndexes(which)
	}
}

// followPluginIndexes makes a store fill its indexes in the background, so that the first
// query does not have to wait for all of that.
func (s *GRPCServer) followPluginIndexes(db *pebble.DB) {
	db.Go(func(context.Context) {
		descs, err := s.db.ListPluginIndexDescriptors()
		if err != nil {
			return // the first query fills them
		}
		for _, desc := range descs {
			if x, err := s.pluginIndexOf(desc); err == nil {
				_ = db.FollowIndex(x.stored, x.open)
			}
		}
	})
}

// QueryIndex runs a query on the index of one shard, for a peer without a replica of it,
// or of all shards that have a replica on this node.
func (s *GRPCServer) QueryIndex(req *cefaspb.QueryIndexRequest, stream cefaspb.Replica_QueryIndexServer) error {
	if req.GetTable() == "" || req.GetIndexName() == "" {
		return status.Error(codes.InvalidArgument, "table and index_name are required")
	}
	ctx := stream.Context()
	var readers []pebble.PartReader
	if req.ShardId != nil {
		sh, part, err := s.askedPart(ctx, req.GetShardId())
		if err != nil {
			return err
		}
		readers = append(readers, partOf(sh.Storage, part))
	} else {
		for _, db := range s.allStores() {
			readers = append(readers, db.Owned())
		}
	}
	desc, ok, err := s.db.GetPluginIndexDescriptor(req.GetTable(), req.GetIndexName())
	switch {
	case err != nil:
		return partErr(err)
	case !ok && req.ShardId != nil: // the caller knows it, so this node or another one will
		return status.Errorf(codes.Aborted, "no plugin index %s/%s yet", req.GetTable(), req.GetIndexName())
	case !ok:
		return status.Errorf(codes.NotFound, "plugin index %s/%s not registered", req.GetTable(), req.GetIndexName())
	}
	x, err := s.pluginIndexOf(desc)
	if err != nil {
		return err
	}
	limit := max(int(req.GetLimit()), 0)
	q := pluginQuery{binds: make(map[string]types.AttributeValue, len(req.GetBinds())), limit: limit, first: limit}
	for name, v := range req.GetBinds() {
		if q.binds[name], err = pbToAttr(v); err != nil {
			return status.Errorf(codes.InvalidArgument, "bind %q: %v", name, err)
		}
	}
	var found []plugin.Candidate
	for _, r := range readers {
		some, err := x.query(ctx, r, q)
		if _, ok := status.FromError(err); !ok {
			err = partErr(err)
		}
		if err != nil {
			return err
		}
		found = append(found, some...)
	}
	for _, c := range x.best(found, q.limit) {
		if err := stream.Send(&cefaspb.IndexCandidate{Key: itemToPB(c.Key), Score: c.Score}); err != nil {
			return err
		}
	}
	return nil
}
