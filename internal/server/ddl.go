package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/core/index"
	"github.com/CefasDb/cefasdb/internal/storage"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// Tables, views and indexes are created and dropped in the catalog, which is on shard 0.
// These functions do it whatever API asks for it, with what the other shards need.

func (c *core) createTable(ctx context.Context, td types.TableDescriptor) (created types.TableDescriptor, err error) {
	unlock := c.lockTables()
	td.KeySchema.Ordered = true
	created, err = c.addTable(ctx, td)
	unlock()
	if err == nil {
		c.tellPeers(ctx)
	}
	return created, err
}

// restoredTable is createTable for a table from a backup, whose caller has locked the tables.
// It keeps the order of its keys: two rows that differ only in how a number is written stay
// two.
func (c *core) restoredTable(ctx context.Context, td types.TableDescriptor) (created types.TableDescriptor, err error) {
	if created, err = c.addTable(ctx, td); err == nil {
		c.tellPeers(ctx)
	}
	return created, err
}

// changeTable changes the descriptor of a table in some steps. The writes that begin after
// it has returned follow the change, on every node.
func (c *core) changeTable(ctx context.Context, name string, steps ...func(*types.TableDescriptor) error) (td types.TableDescriptor, err error) {
	unlock := c.lockTables()
	for _, step := range steps {
		if td, err = c.cat.ChangeTable(name, step); err != nil {
			break
		}
	}
	if err == nil {
		c.updateTableOnShards(td)
	}
	unlock()
	if err == nil {
		c.tellPeers(ctx)
	}
	return td, err
}

func (c *core) addTable(ctx context.Context, td types.TableDescriptor) (created types.TableDescriptor, err error) {
	// Only the leader of the catalog knows that nothing has this name.
	if err := c.db.ReadBarrierCtx(ctx, barrierTimeout); err != nil {
		return td, err
	}
	if _, derived := c.cat.DerivedTable(td.Name); !derived && !c.cat.HasTable(td.Name) {
		if err := c.clearDropped(ctx, td.Name); err != nil {
			return td, fmt.Errorf("table %q: %w", td.Name, err)
		}
	}
	if td.KeySchema.Ordered {
		but, err := c.upgraded(ctx)
		if err != nil {
			return td, err
		}
		td.KeySchema.Ordered = but == "" // else it is like the tables of the earlier version
	}
	if err := c.cat.Create(td); err != nil {
		return td, err
	}
	if created, err = c.cat.Describe(td.Name); err == nil {
		c.addTableToShards(created)
	}
	return created, err
}

// upgraded returns "" if every node has said once that it runs a version like this one, and
// otherwise which one has not. A node of an earlier version writes and looks for other sort
// keys in an ordered table (see types.KeySchema), and its writes do not change views and
// global indexes. One that does not answer can be such a node, unless there are no tables:
// then the cluster is just starting.
//
// With one Raft group, the nodes only know the URLs that clients are sent to. A node that
// does not answer there counts as upgraded, for these may be of no use to other nodes.
func (c *core) upgraded(ctx context.Context) (but string, err error) {
	if c.manager == nil && c.cluster == nil {
		return "", nil
	}
	if known, err := c.db.Has(storage.KeyUpgraded()); known || err != nil {
		return "", err
	}
	older, silent := c.askVersions(ctx)
	switch {
	case older != "":
		return older, nil
	case silent != "" && c.manager == nil:
		return "", nil
	case silent != "" && len(c.cat.List()) > 0:
		return silent + ", and could run an earlier version", nil
	}
	return "", c.db.Set(storage.KeyUpgraded(), []byte{1})
}

// learnUpgraded is upgraded for the leader of the catalog, who asks before one of the nodes
// is down.
func (c *core) learnUpgraded(ctx context.Context) bool {
	if known, err := c.db.Has(storage.KeyUpgraded()); known && err == nil {
		return true
	}
	if c.db.ReadBarrierCtx(ctx, barrierTimeout) != nil {
		return false
	}
	but, err := c.upgraded(ctx)
	return but == "" && err == nil
}

// askVersions says which node runs an earlier version, and which one did not say what
// version it runs.
func (c *core) askVersions(ctx context.Context) (older, silent string) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var mu sync.Mutex
	says := func(id string, format int, err error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case errors.Is(err, cluster.ErrNoPeerAddr):
			silent = "node " + id + " has no address in cluster.grpcPeers"
		case err != nil:
			silent = "node " + id + " does not answer"
		case format < storage.Format:
			older = "node " + id + " runs an earlier version"
		}
	}
	if c.manager != nil {
		answers := c.manager.EachPeer(ctx, func(ctx context.Context, peer *grpc.ClientConn) error {
			_, err := cefaspb.NewReplicaClient(peer).ChangePart(ctx, &cefaspb.ChangePartRequest{})
			return err
		})
		for id, err := range answers {
			switch status.Code(err) {
			case codes.Unimplemented:
				says(id, 0, nil)
			case codes.Unauthenticated, codes.PermissionDenied: // it has the method
				says(id, storage.Format, nil)
			default:
				says(id, storage.Format, err)
			}
		}
		return older, silent
	}
	peers, ok := c.cluster.(interface{ PeerHTTPAddrs() map[string]string })
	if !ok {
		return "", ""
	}
	var asked sync.WaitGroup
	for id, addr := range peers.PeerHTTPAddrs() {
		asked.Go(func() {
			format, err := formatOf(ctx, id, addr)
			says(id, format, err)
		})
	}
	asked.Wait()
	return older, silent
}

// formatOf asks a node for its storage.Format over HTTP.
func formatOf(ctx context.Context, id, addr string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(addr, "/")+"/v1/cluster/status", http.NoBody)
	if err != nil {
		return 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var is struct {
		SelfID string `json:"selfId"`
		Format int    `json:"format"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&is); err != nil {
		return 0, err
	}
	if is.SelfID != id {
		return 0, fmt.Errorf("%s is node %q, not %s", addr, is.SelfID, id)
	}
	return is.Format, nil
}

// dropTable drops a table, with what derives from it.
func (c *core) dropTable(ctx context.Context, name string) error {
	defer c.lockTables()()
	var derived []string
	for _, t := range c.cat.DerivedTables() {
		if t.Base == name {
			derived = append(derived, t.Name)
		}
	}
	drop := c.cat.Drop
	if c.manager != nil {
		drop = c.cat.DropSharded
	}
	if err := drop(name); err != nil {
		return err
	}
	c.forget(derived...)
	if err := c.db.DeletePluginIndexDescriptorsForTable(name); err != nil {
		return err
	}
	c.dropPluginIndexes(func(desc index.Descriptor) bool { return desc.Table == name })
	ctx, cancel := forOthers(ctx, clearTimeout)
	defer cancel()
	_ = c.clearDropped(ctx, name) // what is left goes before a table gets this name again
	return nil
}

// clearTimeout bounds how long a drop waits for the shards to delete the rows, and the
// creation of a table for those that have none, as far as the catalog knows.
const clearTimeout = 2 * time.Second

// forOthers bounds how long a change of the catalog waits for the others, which is not
// needed for the change itself: the caller must still get the answer before its deadline.
func forOthers(ctx context.Context, limit time.Duration) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok {
		limit = min(limit, time.Until(deadline)/2)
	}
	return context.WithTimeout(ctx, limit)
}

// clearDropped deletes the rows of a dropped table that the drop left: those on the other
// shards, and those of writes that began before it. They would be rows of a new table with
// the same name. It returns an error if some may be left.
func (c *core) clearDropped(ctx context.Context, table string) error {
	drop, err := c.cat.RowsLeft(table)
	if err != nil {
		return err
	}
	if c.cat.TableRangeShared(table) {
		if drop != 0 {
			return errors.New("the rows of a dropped table with this name are still stored, among those of another table")
		}
		return nil
	}
	if drop == 0 { // no other shard has rows, unless an older version dropped the table
		var cancel context.CancelFunc
		ctx, cancel = forOthers(ctx, clearTimeout)
		defer cancel()
	}
	err = c.tellParts(ctx, cefaspb.ChangePartRequest_CHANGE_CLEAR, table, c.cat.Clock())
	if drop == 0 {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w (%v)", types.ErrRowsLeft, err)
	}
	return c.cat.RowsCleared(table, drop)
}

func (c *core) createView(ctx context.Context, mv types.MaterializedViewDescriptor) (created types.MaterializedViewDescriptor, err error) {
	create := c.cat.CreateView
	if but, err := c.upgraded(ctx); err != nil {
		return mv, err
	} else if but != "" {
		create = c.cat.CreateViewUnbuilt
	}
	unlock := c.lockTables()
	created, err = create(mv)
	unlock()
	if err == nil {
		c.tellPeers(ctx)
	}
	return created, err
}

func (c *core) dropView(name string) error {
	defer c.lockTables()()
	if err := c.cat.DropView(name); err != nil {
		return err
	}
	c.forget(name)
	return nil
}

func (c *core) createGlobalIndex(ctx context.Context, gi types.GlobalIndexDescriptor) (created types.GlobalIndexDescriptor, err error) {
	create := c.cat.CreateGlobalIndex
	if but, err := c.upgraded(ctx); err != nil {
		return gi, err
	} else if but != "" {
		create = c.cat.CreateGlobalIndexUnbuilt
	}
	unlock := c.lockTables()
	created, err = create(gi)
	unlock()
	if err == nil {
		c.tellPeers(ctx)
	}
	return created, err
}

func (c *core) dropGlobalIndex(name string) error {
	defer c.lockTables()()
	if err := c.cat.DropGlobalIndex(name); err != nil {
		return err
	}
	c.forget(name)
	return nil
}

// tellPeers waits until every node writes and answers with the last change of the catalog.
// The others follow the log of shard 0, which takes them a moment. A node that does not
// answer in time, as in catalogTimeout, may still not have it. If it comes to lead a shard
// later, it does not write there before it does: the leaders note the change in the logs of
// their shards. If a shard has none now, its next leader is asked too.
func (c *core) tellPeers(ctx context.Context) {
	if c.manager == nil {
		return
	}
	ctx, cancel := forOthers(ctx, catalogTimeout)
	defer cancel()
	req := &cefaspb.ChangePartRequest{Clock: c.cat.Clock()}
	noted := newNotes(c.manager)
	var here sync.WaitGroup
	here.Go(func() {
		_ = noted.ask(ctx, func() ([]uint32, error) {
			shards, err := c.knows(ctx, req.GetClock())
			return shards, partErr(err)
		})
	})
	c.manager.EachPeer(ctx, func(ctx context.Context, peer *grpc.ClientConn) error {
		return noted.ask(ctx, func() ([]uint32, error) {
			resp, err := cefaspb.NewReplicaClient(peer).ChangePart(ctx, req)
			return resp.GetNoted(), err
		})
	})
	here.Wait()
}

// notes says which shards do not have a change of the catalog in their log yet.
type notes struct {
	mu      sync.Mutex
	missing map[uint32]bool
	end     func()
	ended   <-chan struct{} // none is missing, or nobody can say so
}

func newNotes(m *cluster.Manager) *notes {
	ended, end := context.WithCancel(context.Background())
	n := &notes{missing: make(map[uint32]bool), end: end, ended: ended.Done()}
	for _, sh := range m.Shards() {
		if sh.Raft != nil || !sh.HasReplica() {
			n.missing[sh.ID] = true
		}
	}
	if !m.EveryPeerHasAddr() {
		end()
	}
	return n
}

// ask asks a node, and again as long as a shard is missing: the node can have come to lead
// it. A node of an earlier version, or one that refuses the call, never says what it leads.
func (n *notes) ask(ctx context.Context, knows func() (shards []uint32, err error)) error {
	for {
		shards, err := knows()
		n.mu.Lock()
		for _, id := range shards {
			delete(n.missing, id)
		}
		if code := status.Code(err); len(n.missing) == 0 || code != codes.OK && code != codes.Unavailable {
			n.end()
		}
		n.mu.Unlock()
		select {
		case <-n.ended:
			return err
		case <-ctx.Done():
			return err
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// knows waits until this node has a change of the catalog, and notes that in the logs of the
// shards that it leads, which it returns: no later leader of them writes without it.
func (c *core) knows(ctx context.Context, clock uint64) (noted []uint32, err error) {
	if err := c.catalogReaches(ctx, clock); err != nil || clock == 0 || c.manager == nil {
		return nil, err
	}
	type note struct {
		shard uint32
		err   error
	}
	shards := slices.DeleteFunc(c.manager.Shards(), func(sh *cluster.Shard) bool { return sh.Raft == nil || !sh.Raft.IsLeader() })
	done := make(chan note, len(shards)) // nobody may be waiting any more
	for _, sh := range shards {
		c.db.Go(func(context.Context) { done <- note{sh.ID, sh.Storage.NoteCatalog()} })
	}
	for range shards {
		select {
		case n := <-done:
			switch {
			case n.err == nil:
				noted = append(noted, n.shard)
			case !leaderChanged(n.err):
				return noted, n.err
			}
		case <-ctx.Done():
			return noted, ctx.Err()
		}
	}
	return noted, nil
}

// forget deletes the rows of dropped views and global indexes that the drop left, in the
// background: see clearDropped. Until then nobody sees them, also in a new view with the
// same name.
func (c *core) forget(names ...string) {
	if len(names) == 0 {
		return
	}
	clock := c.cat.Clock()
	c.db.Go(func(ctx context.Context) {
		for _, name := range names {
			_ = c.tellParts(ctx, cefaspb.ChangePartRequest_CHANGE_FORGET, name, clock)
		}
	})
}

// addTableToShards gives the other shards the descriptor of a table that the
// catalog, on shard 0, just created. It is best effort: only the placement audit
// needs those copies.
func (c *core) addTableToShards(td types.TableDescriptor) {
	c.eachOtherCatalog(func(cat *catalog.Catalog) { _ = cat.Create(td) })
}

// updateTableOnShards is addTableToShards after a change of the descriptor.
func (c *core) updateTableOnShards(td types.TableDescriptor) {
	c.eachOtherCatalog(func(cat *catalog.Catalog) { _ = cat.UpdateTable(td) })
}

func (c *core) eachOtherCatalog(do func(*catalog.Catalog)) {
	c.eachOtherShard(func(sh *cluster.Shard) {
		if cat, err := catalog.New(sh.Storage); err == nil {
			do(cat)
		}
	})
}

// eachOtherShard runs do for the shards but the first one that have a replica on
// this node.
func (c *core) eachOtherShard(do func(*cluster.Shard)) {
	if c.manager == nil {
		return
	}
	for _, sh := range c.manager.Shards() {
		if sh.ID != 0 && sh.HasReplica() {
			do(sh)
		}
	}
}

// sqlCatalog is the catalog of a SQL statement.
type sqlCatalog struct {
	*catalog.Catalog
	core *core
	ctx  context.Context
}

func (s sqlCatalog) Create(td types.TableDescriptor) error {
	_, err := s.core.createTable(s.ctx, td)
	return err
}

func (s sqlCatalog) Drop(name string) error { return s.core.dropTable(s.ctx, name) }

func (s sqlCatalog) CreateView(mv types.MaterializedViewDescriptor) (types.MaterializedViewDescriptor, error) {
	return s.core.createView(s.ctx, mv)
}

func (s sqlCatalog) DropView(name string) error { return s.core.dropView(name) }

func (s sqlCatalog) CreateGlobalIndex(gi types.GlobalIndexDescriptor) (types.GlobalIndexDescriptor, error) {
	return s.core.createGlobalIndex(s.ctx, gi)
}

func (s sqlCatalog) DropGlobalIndex(name string) error { return s.core.dropGlobalIndex(name) }
