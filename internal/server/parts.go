package server

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// Every shard has the entries of its own rows in a GSI, a materialized view or a global
// index. A read of all shards gets a page from each at the same time, and merges them.

// ordered is a read of rows in the order of their keys.
type ordered struct {
	desc    bool
	within  placement.TokenRange // of the base rows
	between func() error         // or nil: see pebble.PartReader.Between; not always after the last row

	// A materialized view or a global index, and the bounds of the keys, or nil.
	table        *derived.Table
	lower, upper []byte

	// Or a GSI partition.
	of   types.TableDescriptor
	gsi  string
	pk   types.AttributeValue
	keys pebble.KeyRange
}

type partVisitor func(key []byte, row storage.Derived) (more bool, err error)

// visit visits the rows that a store has. What visit gets is valid only until it returns.
func (q ordered) visit(ctx context.Context, r pebble.PartReader, visit partVisitor) error {
	if q.table != nil {
		return r.VisitDerived(ctx, q.table, q.lower, q.upper, q.desc, visit)
	}
	q.keys.Desc = q.desc
	return r.VisitGSICtx(ctx, q.of, q.gsi, q.pk, q.keys, func(key, row []byte) (bool, error) {
		return visit(key, storage.Derived{Row: row})
	})
}

// after returns the read of what comes after a key.
func (q ordered) after(key []byte) ordered {
	switch {
	case q.table == nil:
		q.keys.After = key
	case q.desc:
		q.upper = key
	default:
		q.lower = q.table.After(key)
	}
	return q
}

func (q ordered) compare(a, b []byte) int {
	if q.desc {
		a, b = b, a
	}
	return bytes.Compare(a, b)
}

type partRow struct {
	key []byte
	row storage.Derived
}

const (
	firstPageRows = 256
	maxPageRows   = 4096
	maxPageBytes  = 1 << 20
)

// page returns the first rows, n at most, and whether there are more.
func (q ordered) page(ctx context.Context, r pebble.PartReader, n int) (rows []partRow, more bool, err error) {
	size := 0
	err = q.visit(ctx, r, func(key []byte, row storage.Derived) (bool, error) {
		if more = len(rows) >= n || size >= maxPageBytes; more {
			return false, nil
		}
		rows = append(rows, partRow{bytes.Clone(key), row.Clone()})
		size += len(key) + len(row.Row)
		return true, nil
	})
	return rows, more, err
}

// firstPage returns how many rows to read first of a part, one of several, when a reader
// takes about limit rows. The hashes of the partition keys spread the rows of the table, so
// a part has about its share of any of them. It gets some more, so that hardly any read needs
// a second page.
func (q ordered) firstPage(part pebble.Part, parts, limit int) int {
	limit = min(limit, maxPageRows)
	if q.table != nil && !q.table.Unique {
		return limit // each part can have something of every row
	}
	share := 1 / float64(max(parts, 1))
	if part.Owns == nil {
		share = 0
		for _, r := range part.Ranges {
			share += r.Share() / q.within.Share()
		}
	}
	rows := share * float64(limit)
	return min(limit, int(rows+2.5*math.Sqrt(rows))+2)
}

// visitInOrder visits the rows of all shards as if one store had them. limit, if not 0, is
// about how many rows visit takes: it reads few more. A strong read has every earlier write.
func (c *core) visitInOrder(ctx context.Context, q ordered, limit int, strong bool, visit partVisitor) error {
	if c.manager == nil {
		return q.visit(ctx, c.db.Owned().Between(q.between), visit) // the handler has seen to a strong read
	}
	size := firstPageRows
	page := func(pebble.Part) int { return size }
	if limit = max(limit, 0); limit > 0 {
		size = min(limit, maxPageRows)
		parts := len(c.manager.Placement().Shards)
		page = func(part pebble.Part) int { return q.firstPage(part, parts, limit) }
	}
	visited := 0
	add := func(key []byte, row storage.Derived) (more bool, err error) {
		visited++
		return visit(key, row)
	}
	end := func() (more bool, err error) { return true, nil }
	if q.table != nil {
		merge := derived.Merger{Table: q.table, Visit: add}
		add, end = merge.Add, merge.End
	}
	for {
		var mu sync.Mutex
		var rows []partRow
		var last []byte // a shard can have more rows after this key
		err := c.manager.EachPartOf(ctx, q.within, true, func(ctx context.Context, sh *cluster.Shard, part pebble.Part) error {
			some, more, err := c.readPart(ctx, sh, part, q, page(part), strong)
			if err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			rows = append(rows, some...)
			if more && (last == nil || q.compare(some[len(some)-1].key, last) < 0) {
				last = some[len(some)-1].key
			}
			return nil
		})
		if err != nil {
			return err
		}
		slices.SortFunc(rows, func(a, b partRow) int { return q.compare(a.key, b.key) })
		var more bool
		for _, r := range rows {
			if last != nil && q.compare(r.key, last) > 0 {
				break
			}
			if more, err = add(r.key, r.row); err != nil || !more {
				return err
			}
		}
		if more, err = end(); err != nil || !more || last == nil {
			return err
		}
		if q.between != nil {
			if err := q.between(); err != nil {
				return err
			}
		}
		q = q.after(last)
		n := min(limit-visited, maxPageRows) // one part can have them all
		if n <= 0 {
			size = min(2*size, maxPageRows)
			n = size
		}
		page = func(pebble.Part) int { return n }
	}
}

// readPart is page for what one shard has of a part, on this node or a peer.
func (c *core) readPart(ctx context.Context, sh *cluster.Shard, part pebble.Part, q ordered, n int, strong bool) (rows []partRow, more bool, err error) {
	if sh.HasReplica() {
		if strong {
			err = sh.Storage.ReadBarrierCtx(ctx, barrierTimeout)
		}
		if err == nil {
			return q.page(ctx, sh.Storage.Part(part), n)
		}
		if !leaderChanged(err) {
			return nil, false, err
		}
	}
	req := q.request(sh.ID, n, strong)
	err = c.manager.AskPeer(ctx, sh, part, func(ctx context.Context, peer cefaspb.ReplicaClient, begins func() error) (bool, error) {
		if strong {
			_ = begins() // nobody but the leader has an answer
		}
		resp, err := peer.ReadPart(ctx, req)
		rows, more = nil, resp.GetMore()
		for _, r := range resp.GetRows() {
			rows = append(rows, partRow{r.GetKey(), storage.Derived{Time: r.GetTime(), Row: r.GetRow()}})
		}
		return false, err
	})
	if err != nil && !cluster.Moving(err) && ctx.Err() == nil {
		err = status.Error(codes.Unavailable, err.Error())
	}
	return rows, more && len(rows) > 0, err
}

// peerPart is a part of a shard that has no replica on this node.
type peerPart struct {
	core  *core
	ctx   context.Context
	shard *cluster.Shard
	part  pebble.Part
}

// VisitGSI is PartReader.VisitGSI on a peer.
func (p peerPart) VisitGSI(td types.TableDescriptor, idxName string, pk types.AttributeValue, r pebble.KeyRange, visit pebble.RowVisitor) error {
	q := ordered{desc: r.Desc, of: td, gsi: idxName, pk: pk, keys: r}
	for n := firstPageRows; ; n = min(2*n, maxPageRows) {
		rows, left, err := p.core.readPart(p.ctx, p.shard, p.part, q, n, false)
		if err != nil {
			return err
		}
		for _, r := range rows {
			if more, err := visit(r.key, r.row.Row); err != nil || !more {
				return err
			}
		}
		if !left {
			return nil
		}
		q = q.after(rows[len(rows)-1].key)
	}
}

func (q ordered) request(shard uint32, n int, strong bool) *cefaspb.ReadPartRequest {
	req := &cefaspb.ReadPartRequest{ShardId: shard, Limit: int32(n), Strong: strong, Descending: q.desc}
	if q.table != nil {
		req.Table, req.Lower, req.Upper = q.table.Name, q.lower, q.upper
		req.Created, req.Complete = q.table.Created, q.table.Complete
		return req
	}
	req.Table, req.Gsi, req.GsiAfter = q.of.Name, q.gsi, q.keys.After
	req.GsiPk, req.GsiLow, req.GsiHigh = attrToPB(q.pk), attrToPB(q.keys.Low), attrToPB(q.keys.High)
	req.GsiExcludeLow, req.GsiIncludeHigh, req.GsiWholeRows = q.keys.ExcludeLow, q.keys.IncludeHigh, q.keys.Whole
	return req
}

// asked is the inverse of request.
func (c *core) asked(req *cefaspb.ReadPartRequest) (q ordered, err error) {
	orNil := func(b []byte) []byte {
		if len(b) == 0 {
			return nil
		}
		return b
	}
	q.desc = req.GetDescending()
	if req.GetGsi() == "" {
		t, ok := c.cat.DerivedTable(req.GetTable())
		if !ok || t.Created != req.GetCreated() { // one of the two nodes lacks a change of the catalog
			return q, fmt.Errorf("%w, or those of another %s", cluster.ErrReplicaBehind, req.GetTable())
		}
		if t.Complete == 0 {
			known := *t
			known.Complete = req.GetComplete()
			t = &known
		}
		q.table, q.lower, q.upper = t, orNil(req.GetLower()), orNil(req.GetUpper())
		return q, nil
	}
	if q.of, err = c.cat.Describe(req.GetTable()); err != nil {
		return q, err
	}
	q.gsi, q.keys.After = req.GetGsi(), orNil(req.GetGsiAfter())
	q.keys.ExcludeLow, q.keys.IncludeHigh, q.keys.Whole = req.GetGsiExcludeLow(), req.GetGsiIncludeHigh(), req.GetGsiWholeRows()
	for from, to := range map[*cefaspb.AttributeValue]*types.AttributeValue{
		req.GetGsiPk(): &q.pk, req.GetGsiLow(): &q.keys.Low, req.GetGsiHigh(): &q.keys.High,
	} {
		if *to, err = pbToAttr(from); err != nil {
			return q, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	return q, nil
}

// ReadPart is the peer side of readPart.
func (s *GRPCServer) ReadPart(ctx context.Context, req *cefaspb.ReadPartRequest) (*cefaspb.ReadPartResponse, error) {
	sh, part, err := s.askedPart(ctx, req.GetShardId())
	if err != nil {
		return nil, err
	}
	q, err := s.asked(req)
	if err != nil {
		return nil, partErr(err)
	}
	if req.GetStrong() {
		if err := sh.Storage.ReadBarrierCtx(ctx, barrierTimeout); err != nil {
			return nil, partErr(err)
		}
	}
	rows, more, err := q.page(ctx, partOf(sh.Storage, part), min(max(int(req.GetLimit()), 1), maxPageRows))
	if err != nil {
		return nil, partErr(err)
	}
	resp := &cefaspb.ReadPartResponse{More: more, Rows: make([]*cefaspb.PartRow, len(rows))}
	for i, r := range rows {
		resp.Rows[i] = &cefaspb.PartRow{Key: r.key, Row: r.row.Row, Time: r.row.Time}
	}
	return resp, nil
}

// askedPart returns the shard that a peer asks for, and the part of it, or nil for all.
func (s *GRPCServer) askedPart(ctx context.Context, shard uint32) (*cluster.Shard, *pebble.Part, error) {
	if s.manager == nil {
		return nil, nil, status.Error(codes.FailedPrecondition, "cluster: manager not attached")
	}
	sh, ok := s.manager.Shard(shard)
	if !ok {
		return nil, nil, status.Errorf(codes.NotFound, "cluster: shard %d not in placement", shard)
	}
	part, err := s.manager.WantedPart(ctx, sh)
	if err != nil {
		return nil, nil, partErr(err)
	}
	return sh, part, nil
}

func partOf(db *pebble.DB, part *pebble.Part) pebble.PartReader {
	if part == nil {
		return db.Owned()
	}
	return db.Part(*part)
}

// queryPartition returns the rows of a table or a view with a partition key and a sort key
// in [low, high), where null is no bound, in the order of the sort key.
func (c *core) queryPartition(ctx context.Context, td types.TableDescriptor, pk, low, high types.AttributeValue, limit int, strong bool) (items []types.Item, err error) {
	if t, ok := c.view(td.Name); ok {
		err := c.visitView(ctx, t, pk, pebble.KeyRange{Low: low, High: high}, limit, strong, func(item types.Item, _ []byte) (bool, error) {
			items = append(items, item)
			return limit <= 0 || len(items) < limit, nil
		})
		return items, err
	}
	raw, err := storage.AttrCanonicalBytes(pk)
	if err != nil {
		return nil, fmt.Errorf("PK %q: %w", td.KeySchema.PK, err)
	}
	err = c.read(ctx, raw, strong, func(db *pebble.DB) (err error) {
		if low.T == types.AttrNull && high.T == types.AttrNull {
			items, err = db.QueryByPKCtx(ctx, td.Name, td.KeySchema, pk, limit)
		} else {
			items, err = db.QueryByPKRangeCtx(ctx, td.Name, td.KeySchema, pk, low, high, limit)
		}
		return err
	})
	return items, err
}
