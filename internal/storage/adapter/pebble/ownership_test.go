package pebble

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/spatial"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// The tests of this file move the upper half of the token space.
var upperHalf = placement.TokenRange{Start: 1 << 63}

// ownsLowerHalf is the record of a store that has given away the upper half.
func ownsLowerHalf(t *testing.T) *Ownership {
	t.Helper()
	cat := placement.DefaultPlacement(2, "n1", nil, nil, placement.NodeCapacity{}, "")
	cat.Epoch = 7
	o, err := NewOwnership(0, cat)
	requireLockTestSuccess(t, err)
	return o
}

// idIn returns the nth of a series of partition keys, all in the upper half or
// all in the lower one.
func idIn(upper bool, n int) string {
	for i := 0; ; i++ {
		id := fmt.Sprintf("id-%d", i)
		if upperHalf.Contains(storage.TokenForPK([]byte(id))) != upper {
			continue
		}
		if n == 0 {
			return id
		}
		n--
	}
}

func movableTable(name, class string) types.TableDescriptor {
	return types.TableDescriptor{
		Name:         name,
		StorageClass: class,
		KeySchema:    types.KeySchema{PK: "id", SK: "seq"},
		TTLAttribute: "exp",
		AttributeDefinitions: []types.AttributeDefinition{
			{Name: "hits", Type: types.AttributeTypeCounter},
		},
		GSIs: []types.GSIDescriptor{
			{Name: "by_kind", KeySchema: types.KeySchema{PK: "kind", SK: "seq"}},
			{Name: "all_by_kind", KeySchema: types.KeySchema{PK: "kind"}, Projection: types.IndexProjection{Mode: "ALL"}},
		},
		LSIs: []types.LSIDescriptor{{Name: "by_v", SK: "v"}},
		SpatialIndexes: []types.SpatialIndexDescriptor{
			{Name: "by_location", Kind: SpatialKindGeohash, Attributes: []string{"lat", "lon"}, Precision: 4},
		},
	}
}

func movableRow(id string, seq, version int) types.Item {
	return types.Item{
		"id":   streamS(id),
		"seq":  streamS(fmt.Sprintf("%03d", seq)),
		"kind": streamS(fmt.Sprintf("k%d", version%3)),
		"v":    streamS(fmt.Sprintf("%05d", version)),
		"lat":  streamN(fmt.Sprint(version % 80)),
		"lon":  streamN(fmt.Sprint(version % 170)),
		"exp":  streamN(fmt.Sprint(4_000_000_000 + version)),
	}
}

type ownedOp struct {
	name  string
	write bool
	run   func(db *DB, td types.TableDescriptor, id string) error
	want  error // where the store owns the partition
}

func ownedOps() []ownedOp {
	ctx := context.Background()
	key := func(id string) types.Item { return types.Item{"id": streamS(id), "seq": streamS("000")} }
	all := types.AttributeValue{}
	return []ownedOp{
		{"put", true, func(db *DB, td types.TableDescriptor, id string) error {
			return db.PutItemWith(td, movableRow(id, 0, 9), PutOptions{})
		}, nil},
		{"put, failed condition", true, func(db *DB, td types.TableDescriptor, id string) error {
			return db.PutItemWith(td, movableRow(id, 0, 9), PutOptions{Condition: "attribute_exists(nothing)"})
		}, storage.ErrConditionFailed},
		{"put func", true, func(db *DB, td types.TableDescriptor, id string) error {
			_, err := db.PutItemFunc(td, movableRow(id, 0, 9), PutOptions{}, nil)
			return err
		}, nil},
		{"update func", true, func(db *DB, td types.TableDescriptor, id string) error {
			_, _, err := db.UpdateItemFunc(td, key(id), func(types.Item) (types.Item, error) { return movableRow(id, 0, 9), nil })
			return err
		}, nil},
		{"update func, nothing to write", true, func(db *DB, td types.TableDescriptor, id string) error {
			_, _, err := db.UpdateItemFunc(td, key(id), func(types.Item) (types.Item, error) { return nil, nil })
			return err
		}, nil},
		{"delete", true, func(db *DB, td types.TableDescriptor, id string) error {
			return db.DeleteItemWith(td, key(id), DeleteOptions{})
		}, nil},
		{"delete, failed condition", true, func(db *DB, td types.TableDescriptor, id string) error {
			return db.DeleteItemWith(td, key(id), DeleteOptions{Condition: "attribute_exists(nothing)"})
		}, storage.ErrConditionFailed},
		{"delete func", true, func(db *DB, td types.TableDescriptor, id string) error {
			_, err := db.DeleteItemFunc(td, key(id), nil)
			return err
		}, nil},
		{"batch", true, func(db *DB, td types.TableDescriptor, id string) error {
			return db.BatchWriteItem(td, []BatchOp{
				{Op: BatchOpPut, Item: movableRow(idIn(false, 5), 0, 9)},
				{Op: BatchOpDelete, Key: key(id)},
			})
		}, nil},
		{"batch without a prior read", true, func(db *DB, td types.TableDescriptor, id string) error {
			plain := types.TableDescriptor{Name: td.Name, KeySchema: td.KeySchema}
			return db.BatchWriteItem(plain, []BatchOp{{Op: BatchOpPut, Item: movableRow(id, 0, 9)}})
		}, nil},
		{"batch, only a check", false, func(db *DB, td types.TableDescriptor, id string) error {
			return db.BatchWriteItemCheckedCtx(ctx, td, nil, []BatchCheck{{Key: key(id), Condition: "attribute_exists(id)"}})
		}, nil},
		{"atomic", true, func(db *DB, td types.TableDescriptor, id string) error {
			_, err := db.AtomicUpdate(td, key(id), AtomicOptions{Actions: []AtomicAction{{Kind: AtomicActionAddReturn, Attribute: "hits", Value: streamN("1")}}})
			return err
		}, nil},
		{"get", false, func(db *DB, td types.TableDescriptor, id string) error {
			_, err := db.GetItem(td.Name, td.KeySchema, key(id))
			return err
		}, nil},
		{"get, no such row", false, func(db *DB, td types.TableDescriptor, id string) error {
			_, err := db.GetItem(td.Name, td.KeySchema, types.Item{"id": streamS(id), "seq": streamS("x")})
			return err
		}, types.ErrItemNotFound},
		{"get by key bytes", false, func(db *DB, td types.TableDescriptor, id string) error {
			_, err := db.GetEncodedItemByKeyBytes(td.Name, []byte(id), []byte("000"))
			return err
		}, nil},
		{"batch get", false, func(db *DB, td types.TableDescriptor, id string) error {
			_, err := db.BatchGetItem(td.Name, td.KeySchema, []types.Item{key(idIn(false, 5)), key(id)})
			return err
		}, nil},
		{"query", false, func(db *DB, td types.TableDescriptor, id string) error {
			_, err := db.QueryByPK(td.Name, td.KeySchema, streamS(id), 0)
			return err
		}, nil},
		{"query a range", false, func(db *DB, td types.TableDescriptor, id string) error {
			_, err := db.QueryByPKRange(td.Name, td.KeySchema, streamS(id), streamS("0"), all, 0)
			return err
		}, nil},
		{"query an LSI", false, func(db *DB, td types.TableDescriptor, id string) error {
			_, err := db.QueryByLSI(td, "by_v", streamS(id), QueryOptions{})
			return err
		}, nil},
	}
}

func storeDigest(t *testing.T, db *DB) uint64 {
	t.Helper()
	it, err := db.iterNoLane([]byte(storage.Namespace), []byte("cefas0")) // also while it is loading
	requireLockTestSuccess(t, err)
	defer it.Close()
	var sum uint64
	for ok := it.First(); ok; ok = it.Next() {
		sum = sum*31 + storage.TokenForPK(slices.Concat(it.Key(), []byte{0}, it.Value()))
	}
	requireLockTestSuccess(t, it.Error())
	return sum
}

// Every operation on one partition fails, without any effect, when the store does
// not have the partition. A partition that is moving takes no write.
func TestStoreServesOnlyItsPartitions(t *testing.T) {
	for _, class := range []string{types.StorageClassDisk, types.StorageClassMemory} {
		for _, op := range ownedOps() {
			t.Run(class+"/"+op.name, func(t *testing.T) {
				db := openChangeLogTestDB(t)
				td := movableTable("rows", class)
				mine, other := idIn(false, 0), idIn(true, 0)
				for _, id := range []string{mine, other, idIn(false, 5)} {
					requireLockTestSuccess(t, db.PutItemWith(td, movableRow(id, 0, 1), PutOptions{}))
				}
				expect := func(state, id string, want error) {
					t.Helper()
					before := storeDigest(t, db)
					if err := op.run(db, td, id); !errors.Is(err, want) || (want == nil) != (err == nil) {
						t.Errorf("%s: err = %v, want %v", state, err, want)
					}
					if want != nil && storeDigest(t, db) != before {
						t.Errorf("%s: the refused operation changed the store", state)
					}
				}
				if op.want == nil {
					expect("no record", other, nil)
				}

				release := db.HoldRange(upperHalf)
				held := op.want
				if op.write && op.want == nil && op.name != "update func, nothing to write" {
					held = ErrRangeBusy
				}
				expect("held", other, held)
				expect("next to the held range", mine, op.want)
				release()

				requireLockTestSuccess(t, db.SetOwnership(ownsLowerHalf(t), 0))
				expect("given away", other, ErrNotOwner)
				expect("kept", mine, op.want)

				db.StoreReplacing()
				if !op.write {
					expect("loading a snapshot", mine, ErrLoading)
					applyRecord(t, db, ownsLowerHalf(t))
					expect("following the log after it", mine, ErrLoading)
				}
				requireLockTestSuccess(t, db.StoreReplaced())
				expect("after loading", mine, op.want)
				expect("given away, after loading", other, ErrNotOwner)
			})
		}
	}
}

// applyRecord gives a store a record as the log does.
func applyRecord(t *testing.T, db *DB, o *Ownership) {
	t.Helper()
	raw, err := encodeOwnership(o)
	requireLockTestSuccess(t, err)
	b := db.Batch()
	defer b.Close()
	requireLockTestSuccess(t, b.Set(storage.OwnershipKey, raw, nil))
	requireLockTestSuccess(t, db.ApplyCommittedBatch(b.Repr(), nil))
}

// The error says where the partition is, and the record survives a restart.
func TestOwnershipSurvivesRestart(t *testing.T) {
	path := t.TempDir()
	db, err := Open(Options{Path: path})
	requireLockTestSuccess(t, err)
	if db.Ownership() != nil {
		t.Fatal("a new store has a record")
	}
	requireLockTestSuccess(t, db.SetOwnership(ownsLowerHalf(t), 0))
	requireLockTestSuccess(t, db.Close())

	db = openChangeLogTestDBWithOptions(t, Options{Path: path})
	td := movableTable("rows", "")
	err = db.PutItemWith(td, movableRow(idIn(true, 0), 0, 1), PutOptions{})
	var moved *NotOwnerError
	if !errors.As(err, &moved) || moved.Ownership.Epoch() != 7 || len(moved.Ownership.Placement.Shards) != 2 {
		t.Fatalf("err = %v, want the placement of epoch 7", err)
	}
	requireLockTestSuccess(t, db.PutItemWith(td, movableRow(idIn(false, 0), 0, 1), PutOptions{}))
}

// A shard that does not serve requests under a placement owns nothing, whatever
// ranges it is to get.
func TestOwnershipOfAShardWithoutTraffic(t *testing.T) {
	cat := placement.DefaultPlacement(2, "n1", nil, nil, placement.NodeCapacity{}, "")
	cat.Shards[1].State = placement.ShardStateCreating
	o, err := NewOwnership(1, cat)
	requireLockTestSuccess(t, err)
	if o.Owns(1<<63) || o.Covers([]placement.TokenRange{upperHalf}) {
		t.Fatal("a shard in creation owns its future range")
	}
	if _, err := NewOwnership(2, cat); err == nil {
		t.Fatal("no error for a shard that does not exist")
	}
}

func TestOwnershipCovers(t *testing.T) {
	o := ownsLowerHalf(t)
	for _, tc := range []struct {
		ranges []placement.TokenRange
		want   bool
	}{
		{[]placement.TokenRange{{Start: 0, End: 1 << 63}}, true},
		{[]placement.TokenRange{{Start: 5, End: 9}, {Start: 100, End: 1 << 63}}, true},
		{nil, true},
		{[]placement.TokenRange{{Start: 5, End: 1<<63 + 1}}, false},
		{[]placement.TokenRange{{Start: 5, End: 9}, upperHalf}, false},
		{[]placement.TokenRange{{}}, false},
	} {
		if got := o.Covers(tc.ranges); got != tc.want {
			t.Errorf("Covers(%v) = %v", tc.ranges, got)
		}
		if !(*Ownership)(nil).Covers(tc.ranges) {
			t.Errorf("a store without a record does not cover %v", tc.ranges)
		}
	}
}

func TestOwnershipOverlaps(t *testing.T) {
	o := ownsLowerHalf(t)
	for _, tc := range []struct {
		r    placement.TokenRange
		want bool
	}{
		{placement.TokenRange{Start: 0, End: 1}, true},
		{placement.TokenRange{Start: 1<<63 - 1, End: 1 << 63}, true},
		{placement.TokenRange{Start: 1<<63 - 1, End: 0}, true},
		{upperHalf, false},
		{placement.TokenRange{Start: 1 << 63, End: 1<<63 + 1}, false},
		{placement.TokenRange{Start: 1 << 63, End: 1}, true}, // around the end
		{placement.TokenRange{}, true},                       // all
	} {
		if got := o.Overlaps(tc.r); got != tc.want {
			t.Errorf("Overlaps(%v) = %v", tc.r, got)
		}
		if !(*Ownership)(nil).Overlaps(tc.r) {
			t.Errorf("a store without a record does not overlap %v", tc.r)
		}
	}
}

type manyRead struct {
	name string
	run  func(r PartReader, td types.TableDescriptor) ([]types.Item, error)
}

func manyReads() []manyRead {
	return []manyRead{
		{"table", func(r PartReader, td types.TableDescriptor) (out []types.Item, err error) {
			err = r.ScanTableWithCtx(context.Background(), td.Name, func(item types.Item) bool { out = append(out, item); return true })
			return out, err
		}},
		{"GSI, keys only", func(r PartReader, td types.TableDescriptor) ([]types.Item, error) {
			return collectRows(0, func(visit RowVisitor) error { return r.VisitGSI(td, "by_kind", streamS("k1"), KeyRange{}, visit) })
		}},
		{"GSI, all", func(r PartReader, td types.TableDescriptor) ([]types.Item, error) {
			return collectRows(0, func(visit RowVisitor) error { return r.VisitGSI(td, "all_by_kind", streamS("k1"), KeyRange{}, visit) })
		}},
		{"spatial", func(r PartReader, td types.TableDescriptor) ([]types.Item, error) {
			return r.SpatialQueryItems(td, "by_location", SpatialQuery{BBox: &spatial.BBox{MinLat: 0, MaxLat: 3, MinLon: 0, MaxLon: 3}})
		}},
	}
}

// A read of many partitions returns the rows of its part, and fails if the store
// has given one of the partitions away.
func TestPartReads(t *testing.T) {
	for _, class := range []string{types.StorageClassDisk, types.StorageClassMemory} {
		db := openChangeLogTestDB(t)
		td := movableTable("rows", class)
		for i := range 40 {
			requireLockTestSuccess(t, db.PutItemWith(td, movableRow(idIn(i%2 == 1, i), 0, 1), PutOptions{}))
		}
		lower := Part{Ranges: []placement.TokenRange{{End: 1 << 63}}}
		upper := Part{Ranges: []placement.TokenRange{upperHalf}}
		odd := Part{Owns: func(token uint64) bool { return token%2 == 1 }}
		check := func(state string, read manyRead, r PartReader, want int, owns func(token uint64) bool) {
			t.Helper()
			items, err := read.run(r, td)
			if err != nil || len(items) != want {
				t.Errorf("%s, %s, %s: %d rows, %v; want %d", class, read.name, state, len(items), err, want)
			}
			for _, item := range items {
				if !owns(storage.TokenForPK([]byte(item["id"].S))) {
					t.Errorf("%s, %s, %s: got row %s of another part", class, read.name, state, item["id"].S)
				}
			}
		}
		any := func(uint64) bool { return true }
		isLower := func(token uint64) bool { return !upperHalf.Contains(token) }
		oddRows := 0
		for i := range 40 {
			oddRows += int(storage.TokenForPK([]byte(idIn(i%2 == 1, i))) % 2)
		}
		for _, read := range manyReads() {
			check("all", read, PartReader{db: db}, 40, any)
			check("lower", read, db.Part(lower), 20, isLower)
			check("upper", read, db.Part(upper), 20, upperHalf.Contains)
			check("odd", read, db.Part(odd), oddRows, odd.Owns)
		}

		requireLockTestSuccess(t, db.SetOwnership(ownsLowerHalf(t), 0))
		for _, read := range manyReads() {
			check("lower, after the move", read, db.Part(lower), 20, isLower)
			check("the store's own, after the move", read, PartReader{db: db}, 20, isLower)
			for _, part := range []Part{upper, {Ranges: []placement.TokenRange{{}}}} {
				if items, err := read.run(db.Part(part), td); !errors.Is(err, ErrNotOwner) || len(items) > 0 {
					t.Errorf("%s, %s: %d rows, err = %v, want ErrNotOwner", class, read.name, len(items), err)
				}
			}
		}
		db.StoreReplacing()
		applyRecord(t, db, ownsLowerHalf(t))
		for _, read := range manyReads() {
			if _, err := read.run(db.Part(lower), td); !errors.Is(err, ErrLoading) {
				t.Errorf("%s, %s: err = %v, want ErrLoading", class, read.name, err)
			}
		}
		requireLockTestSuccess(t, db.StoreReplaced())
		for _, read := range manyReads() {
			check("lower, after a snapshot", read, db.Part(lower), 20, isLower)
		}
	}
}

func TestTextQueryChecksThePartition(t *testing.T) {
	db, td := textDB(t)
	mine, other := idIn(false, 0), idIn(true, 0)
	for _, id := range []string{mine, other} {
		requireLockTestSuccess(t, db.PutItemWith(td, textEvent(id, "1", "disk is full", time.Now().Unix()+3600), PutOptions{}))
	}
	requireLockTestSuccess(t, db.SetOwnership(ownsLowerHalf(t), 0))
	for _, search := range []string{"full", "is"} { // from the postings, from the rows
		query := func(id string) (int, error) {
			res, err := db.TextQuery(context.Background(), td, types.TextQuery{IndexName: "message", PKValue: streamS(id), Search: search})
			return len(res.Items), err
		}
		if n, err := query(mine); err != nil || n != 1 {
			t.Errorf("%q: %d rows, %v", search, n, err)
		}
		if _, err := query(other); !errors.Is(err, ErrNotOwner) {
			t.Errorf("%q: err = %v, want ErrNotOwner", search, err)
		}
	}
}

// tableKeys returns every key and value of the tables: rows and index entries.
func tableKeys(t *testing.T, db *DB) []string {
	t.Helper()
	it, err := db.Iter(storage.PrefixTables())
	requireLockTestSuccess(t, err)
	defer it.Close()
	var out []string
	for ok := it.First(); ok; ok = it.Next() {
		out = append(out, fmt.Sprintf("%q=%q", it.Key(), it.Value()))
	}
	requireLockTestSuccess(t, it.Error())
	return out
}

// After a move, the store that got the rows and the one that gave them away have
// the same bytes as stores that never had anything else, and no change records.
func TestCopyAndDropRange(t *testing.T) {
	ctx := context.Background()
	text := textTable()
	text.StreamSpecification = &types.StreamSpecification{StreamEnabled: true, StreamViewType: types.StreamViewTypeNewAndOldImages}
	stream := movableTable("rows", "")
	stream.StreamSpecification = text.StreamSpecification
	ranges := map[string]placement.TokenRange{
		"suffix":      upperHalf,
		"middle":      {Start: 1 << 61, End: 3 << 61},
		"wraps":       {Start: 7 << 61, End: 1 << 61},
		"whole space": {},
	}
	for name, rng := range ranges {
		for _, td := range []types.TableDescriptor{stream, movableTable("cache", types.StorageClassMemory), text} {
			t.Run(name+"/"+td.Name, func(t *testing.T) {
				rnd := rand.New(rand.NewPCG(1, uint64(len(name)+len(td.Name))))
				src, dst := openChangeLogTestDB(t), openChangeLogTestDB(t)
				for _, db := range []*DB{src, dst} {
					raw, err := json.Marshal(td)
					requireLockTestSuccess(t, err)
					requireLockTestSuccess(t, db.Set(storage.KeyCatalog(td.Name), raw))
				}
				rows := make(map[[2]int]types.Item)
				change := func(n int) {
					for range n {
						at := [2]int{rnd.IntN(60), rnd.IntN(4)}
						id := fmt.Sprintf("id-%d", at[0])
						item := movableRow(id, at[1], rnd.IntN(1000))
						if td.Name == text.Name {
							item = textEvent(id, fmt.Sprint(at[1]), fmt.Sprintf("message number %d", rnd.IntN(1000)), 4_000_000_000)
						}
						if rnd.IntN(4) == 0 {
							delete(rows, at)
							requireLockTestSuccess(t, src.DeleteItemWith(td, keyItemFromItem(item, td.KeySchema), DeleteOptions{}))
							continue
						}
						if td.Name != text.Name && rnd.IntN(3) == 0 {
							item["hits"] = streamN("7") // a counter, that no put can write
						}
						rows[at] = item
						requireLockTestSuccess(t, src.PutItemWith(td, item, PutOptions{AllowCounterWrite: true}))
					}
				}
				change(300)
				requireLockTestSuccess(t, dst.PutItemWith(td, func() types.Item {
					if td.Name == text.Name {
						return textEvent("left over", "1", "message", 4_000_000_000)
					}
					return movableRow("left over", 1, 1)
				}(), PutOptions{}))
				requireLockTestSuccess(t, dst.ClearTables())
				if got := tableKeys(t, dst); len(got) > 0 {
					t.Fatalf("ClearTables left %v", got)
				}
				log := func(db *DB) uint64 { n, _ := db.CurrentChangeIndex(); return n }
				dstLog := log(dst)

				inRange := func() (n int64) {
					for _, item := range rows {
						if rng.Contains(storage.TokenForPK([]byte(item[td.KeySchema.PK].S))) {
							n++
						}
					}
					return n
				}
				n, written, err := dst.CopyRange(ctx, src, MovedTable{TableDescriptor: td}, rng)
				if err != nil || n != inRange() || written != n {
					t.Fatalf("first copy: %d rows, %d written, %v; want %d", n, written, err, inRange())
				}
				change(40)
				n, written, err = dst.CopyRange(ctx, src, MovedTable{TableDescriptor: td}, rng)
				if err != nil || n != inRange() || written > 40 {
					t.Fatalf("second copy: %d rows, %d written, %v; want %d", n, written, err, inRange())
				}
				if _, written, err = dst.CopyRange(ctx, src, MovedTable{TableDescriptor: td}, rng); err != nil || written != 0 {
					t.Fatalf("copy without changes: %d written, %v", written, err)
				}
				srcLog := log(src)
				dropped, err := src.DropRange(ctx, MovedTable{TableDescriptor: td}, rng)
				if err != nil || dropped != inRange() {
					t.Fatalf("dropped %d rows, %v; want %d", dropped, err, inRange())
				}
				if log(dst) != dstLog || log(src) != srcLog {
					t.Error("the move wrote change records")
				}

				for _, side := range []struct {
					name string
					db   *DB
					has  func(uint64) bool
				}{
					{"new", dst, rng.Contains},
					{"old", src, func(token uint64) bool { return !rng.Contains(token) }},
				} {
					plain := td
					plain.StreamSpecification = nil
					want := openChangeLogTestDBWithOptions(t, Options{ChangeLogMode: ChangeLogModeOff})
					for _, item := range rows {
						if side.has(storage.TokenForPK([]byte(item[td.KeySchema.PK].S))) {
							requireLockTestSuccess(t, want.PutItemWith(plain, item, PutOptions{AllowCounterWrite: true}))
						}
					}
					got := slices.DeleteFunc(tableKeys(t, side.db), func(kv string) bool {
						return side.db == src && td.Name == text.Name && bytes.Contains([]byte(kv), []byte("cdc-custody"))
					})
					if exp := tableKeys(t, want); !slices.Equal(got, exp) {
						t.Errorf("%s store has %d keys, want %d", side.name, len(got), len(exp))
					}
					if td.StorageClass == types.StorageClassMemory {
						items, err := side.db.ScanTable(td.Name, 0)
						if err != nil || len(items) != len(rows)-int(inRange()) && side.db == src || len(items) != int(inRange()) && side.db == dst {
							t.Errorf("%s store: scan of %d rows, %v", side.name, len(items), err)
						}
					}
				}
			})
		}
	}
}

// The destination of a move catches up with the writes that go on meanwhile, from
// the list of the rows that they change. A lost entry would lose a write.
func TestWatchFindsEveryChange(t *testing.T) {
	ctx := context.Background()
	src, dst := openChangeLogTestDB(t), openChangeLogTestDB(t)
	tables := []types.TableDescriptor{movableTable("rows", ""), movableTable("cache", types.StorageClassMemory)}
	const writers, rows = 8, 20
	write := func(rnd *rand.Rand, writer int) error {
		td := tables[rnd.IntN(len(tables))]
		id := fmt.Sprintf("w%d-%d", writer, rnd.IntN(rows))
		item := movableRow(id, 0, rnd.IntN(1000))
		key := keyItemFromItem(item, td.KeySchema)
		switch rnd.IntN(5) {
		case 0:
			return src.DeleteItemWith(td, key, DeleteOptions{})
		case 1:
			return src.BatchWriteItem(td, []BatchOp{{Op: BatchOpPut, Item: item}, {Op: BatchOpDelete, Key: types.Item{"id": streamS(id), "seq": streamS("9")}}})
		case 2:
			key["id"] = streamS("counter-" + id) // no put may write a row with a counter
			_, err := src.AtomicUpdate(td, key, AtomicOptions{Actions: []AtomicAction{{Kind: AtomicActionAddReturn, Attribute: "hits", Value: streamN("1")}}})
			return err
		}
		return src.PutItemWith(td, item, PutOptions{})
	}
	seed := rand.New(rand.NewPCG(1, 1))
	for range 200 {
		requireLockTestSuccess(t, write(seed, seed.IntN(writers)))
	}

	watch := src.WatchRange(upperHalf)
	defer watch.Stop()
	for _, td := range tables {
		_, _, err := dst.CopyRange(ctx, src, MovedTable{TableDescriptor: td}, upperHalf)
		requireLockTestSuccess(t, err)
	}
	copyChanged := func() (n int64) {
		byTable := make(map[string][]string)
		keys, emptied := watch.Take()
		if len(emptied) > 0 {
			t.Fatalf("the watch lists the tables %v", emptied)
		}
		for _, key := range keys {
			table, ok := storage.TableFromKey([]byte(key))
			token, _ := storage.PrimaryTokenFromKey([]byte(key))
			if !ok || !upperHalf.Contains(token) {
				t.Fatalf("the watch lists %q", key)
			}
			byTable[table] = append(byTable[table], key)
		}
		for _, td := range tables {
			written, err := dst.CopyRows(ctx, src, MovedTable{TableDescriptor: td}, byTable[td.Name])
			requireLockTestSuccess(t, err)
			n += written
		}
		return n
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(2, uint64(w)))
			for !stop.Load() {
				if err := write(rnd, w); err != nil && !errors.Is(err, ErrRangeBusy) {
					t.Error(err)
				}
			}
		})
	}
	var caught int64
	for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); {
		caught += copyChanged()
	}
	release := src.HoldRange(upperHalf)
	caught += copyChanged()
	from, to := src.SnapshotRange(upperHalf), dst.SnapshotRange(upperHalf)
	stop.Store(true)
	wg.Wait()
	release()
	if caught == 0 {
		t.Fatal("no write went on during the copy")
	}
	moved := []MovedTable{{TableDescriptor: tables[0]}, {TableDescriptor: tables[1]}}
	n, sum, err := from.Digest(ctx, moved)
	requireLockTestSuccess(t, err)
	n2, sum2, err := to.Digest(ctx, []MovedTable{moved[1], moved[0]})
	if err != nil || n == 0 || n != n2 || sum != sum2 {
		t.Fatalf("digest of the source %d/%x, of the destination %d/%x, %v", n, sum, n2, sum2, err)
	}
	requireLockTestSuccess(t, errors.Join(from.Close(), to.Close()))

	watch.Take()
	requireLockTestSuccess(t, src.PutItemWith(tables[0], movableRow("dropped", 0, 1), PutOptions{}))
	requireLockTestSuccess(t, src.DeleteTableData(tables[1].Name))
	if _, emptied := watch.Take(); !slices.Equal(emptied, []string{tables[1].Name}) {
		t.Errorf("the watch lists the tables %v, want %q", emptied, tables[1].Name)
	}
	requireLockTestSuccess(t, dst.DeleteTableData(tables[1].Name))

	// The rows of the lower half that the last batches wrote are not in dst. Drop
	// them from src, so that both stores must have the same keys.
	for _, td := range tables {
		if _, err := src.DropRange(ctx, MovedTable{TableDescriptor: td}, placement.TokenRange{End: 1 << 63}); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(tableKeys(t, src), tableKeys(t, dst)) {
		t.Error("the index entries of the stores differ")
	}
}

// TestWatchLimit checks which writes wait for the copy, and until when.
func TestWatchLimit(t *testing.T) {
	db := openChangeLogTestDB(t)
	td := movableTable("events", "")
	// The ids of the upper half of the tokens, which moves, and of the lower one.
	var moving, staying []string
	for i := 0; len(moving) < 20 || len(staying) < 20; i++ {
		id := fmt.Sprintf("row-%d", i)
		if upperHalf.Contains(storage.TokenForPK([]byte(id))) {
			moving = append(moving, id)
		} else {
			staying = append(staying, id)
		}
	}
	put := func(ids ...string) error {
		ops := make([]BatchOp, 0, len(ids))
		for _, id := range ids {
			ops = append(ops, BatchOp{Op: BatchOpPut, Item: movableRow(id, 0, 1)})
		}
		return db.BatchWriteItem(td, ops)
	}
	refused := func(what string, ids ...string) <-chan struct{} {
		t.Helper()
		var busy *RangeBusyError
		if err := put(ids...); !errors.As(err, &busy) {
			t.Fatalf("%s: error %v, want ErrRangeBusy", what, err)
		}
		select {
		case <-busy.Done:
			t.Fatalf("%s: the write should wait", what)
		default:
		}
		return busy.Done
	}
	allowed := func(what string, ids ...string) {
		t.Helper()
		if err := put(ids...); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	woken := func(what string, done <-chan struct{}) {
		t.Helper()
		select {
		case <-done:
		default:
			t.Fatalf("%s: the write still waits", what)
		}
	}
	listed := func(watch *RangeWatch, want ...string) {
		t.Helper()
		keys, _ := watch.Take()
		if len(keys) != len(want) {
			t.Fatalf("the watch lists %d rows, want %d", len(keys), len(want))
		}
	}

	watch := db.WatchRange(upperHalf)
	allowed("no limit", moving[:5]...)
	watch.Limit(6)
	allowed("the last free place", moving[5])
	first := refused("no place", moving[6])
	allowed("rows of the list", moving[0], moving[5])
	allowed("the other half", staying...)
	refused("a batch with one row too many", staying[0], moving[0], moving[6])
	if _, err := db.GetItem(td.Name, td.KeySchema, types.Item{"id": streamS(moving[6]), "seq": streamS("000")}); !errors.Is(err, types.ErrItemNotFound) {
		t.Fatalf("a refused write had an effect: %v", err)
	}

	watch.Copied(1) // too few to matter
	refused("still no place", moving[6])
	watch.Copied(4)
	woken("two more places", first)
	allowed("two more places", moving[6])
	allowed("a batch with more rows than places", moving[7:12]...)
	second := refused("no place again", moving[12])
	listed(watch, moving[:12]...)
	woken("an empty list", second)
	allowed("an empty list", moving[:8]...)
	third := refused("full again", moving[8])
	watch.Limit(0)
	woken("no limit any more", third)
	allowed("no limit any more", moving[8:]...)
	watch.Copied(100)
	allowed("Copied sets no limit", moving...)
	listed(watch, moving...)

	watch.Limit(1)
	allowed("the only place", moving[0])
	last := refused("the only place is taken", moving[1])
	requireLockTestSuccess(t, db.DeleteTableData(td.Name)) // is on no list
	watch.Stop()
	woken("the watch ends", last)
	allowed("the watch ends", moving...)
}

// A row can be older than the table's TTL setting, and have no valid time.
func TestMoveRowWithoutAValidTTL(t *testing.T) {
	src, dst := openChangeLogTestDB(t), openChangeLogTestDB(t)
	td := types.TableDescriptor{Name: "rows", KeySchema: types.KeySchema{PK: "id"}}
	id := idIn(true, 0)
	requireLockTestSuccess(t, src.PutItemWith(td, types.Item{"id": streamS(id), "exp": streamS("never")}, PutOptions{}))
	td.TTLAttribute = "exp"
	if n, _, err := dst.CopyRange(context.Background(), src, MovedTable{TableDescriptor: td}, upperHalf); err != nil || n != 1 {
		t.Fatalf("copied %d rows, %v", n, err)
	}
	if n, err := src.DropRange(context.Background(), MovedTable{TableDescriptor: td}, upperHalf); err != nil || n != 1 {
		t.Fatalf("dropped %d rows, %v", n, err)
	}
	requireLockTestSuccess(t, dst.PutItemWith(td, types.Item{"id": streamS(id), "exp": streamN("5")}, PutOptions{}))
}

// The reaper leaves alone the rows that are moving or have moved, and expires the
// others.
func TestReaperSkipsMovedRows(t *testing.T) {
	db := openChangeLogTestDB(t)
	td := types.TableDescriptor{Name: "rows", KeySchema: types.KeySchema{PK: "id"}, TTLAttribute: "exp"}
	const each = 30
	for i := range each {
		for _, upper := range []bool{false, true} {
			requireLockTestSuccess(t, db.PutItemWith(td, types.Item{"id": streamS(idIn(upper, i)), "exp": streamN("5")}, PutOptions{}))
		}
	}
	rows := func() (n int) {
		it, err := db.Iter(storage.PrefixPrimaryAll(td.Name))
		requireLockTestSuccess(t, err)
		defer it.Close()
		for ok := it.First(); ok; ok = it.Next() {
			n++
		}
		return n
	}
	// A batch smaller than the moved rows: they must not use it up.
	reaper := NewReaper(db, tableList{td}, nil, ReaperConfig{BatchSize: each})
	release := db.HoldRange(upperHalf)
	requireLockTestSuccess(t, reaper.Tick(context.Background()))
	if got := rows(); got != each {
		t.Fatalf("during the move: %d rows left, want %d", got, each)
	}
	requireLockTestSuccess(t, db.SetOwnership(ownsLowerHalf(t), 0))
	release()
	requireLockTestSuccess(t, reaper.Tick(context.Background()))
	if got := rows(); got != each {
		t.Fatalf("after the move: %d rows left, want %d", got, each)
	}
}

type tableList []types.TableDescriptor

func (l tableList) List() []types.TableDescriptor { return l }

// HoldRange returns once the writes that came before it have ended, and holds
// only its range.
func TestHoldRangeWaitsForWrites(t *testing.T) {
	db := openChangeLogTestDB(t)
	model := newRaftLogModel(db)
	model.auto = true
	db.AttachReplicator(model)
	td := types.TableDescriptor{Name: "rows", KeySchema: types.KeySchema{PK: "id"}}
	put := func(id string) error { return db.PutItemWith(td, types.Item{"id": streamS(id)}, PutOptions{}) }

	model.gate, model.parked = make(chan struct{}), make(chan struct{})
	gate := model.gate
	first := make(chan error, 1)
	go func() { first <- put(idIn(true, 0)) }()
	<-model.parked
	held := make(chan func(), 1)
	go func() { held <- db.HoldRange(upperHalf) }()
	select {
	case <-held:
		t.Fatal("held the range while a write to it was in progress")
	case <-time.After(50 * time.Millisecond):
	}
	close(gate)
	requireLockTestSuccess(t, <-first)
	release := <-held

	var busy *RangeBusyError
	if err := put(idIn(true, 1)); !errors.As(err, &busy) {
		t.Fatalf("write to the held range: %v", err)
	}
	requireLockTestSuccess(t, put(idIn(false, 0)))
	select {
	case <-busy.Done:
		t.Fatal("Done is closed during the hold")
	default:
	}
	release()
	release() // again, with no effect
	<-busy.Done
	requireLockTestSuccess(t, put(idIn(true, 1)))
}

// A new leader can accept a write before it has applied the record that is ahead
// of it in the log. The write then fails, and so does no other write that shares
// its log entry.
func TestRecordAheadInTheLog(t *testing.T) {
	db := openChangeLogTestDB(t)
	db.keyLocks = new(primaryLocks) // or the two writes can need the same lock
	model := newRaftLogModel(db)
	model.auto = true
	db.AttachReplicator(model)
	td := types.TableDescriptor{Name: "rows", KeySchema: types.KeySchema{PK: "id"}}
	row := func(id string) types.Item { return types.Item{"id": streamS(id)} }
	record := func() []byte {
		b := db.Batch()
		defer b.Close()
		raw, err := encodeOwnership(ownsLowerHalf(t))
		requireLockTestSuccess(t, err)
		requireLockTestSuccess(t, b.Set(storage.OwnershipKey, raw, nil))
		return bytes.Clone(b.Repr())
	}()

	mine, other := idIn(false, 0), idIn(true, 0)
	merged := &mergingReplicator{db: db, first: record}
	db.AttachReplicator(merged)
	errs := make(map[string]error)
	var mu sync.Mutex
	var wg sync.WaitGroup
	merged.wait = 2
	for _, id := range []string{mine, other} {
		wg.Go(func() {
			err := db.PutItemWith(td, row(id), PutOptions{})
			mu.Lock()
			defer mu.Unlock()
			errs[id] = err
		})
	}
	wg.Wait()
	if errs[mine] != nil {
		t.Errorf("the write to a partition of the store failed: %v", errs[mine])
	}
	if !errors.Is(errs[other], ErrNotOwner) {
		t.Errorf("the write to the partition that moved: %v", errs[other])
	}
	if _, err := db.GetItem(td.Name, td.KeySchema, row(mine)); err != nil {
		t.Errorf("read the row that was written: %v", err)
	}
	if _, err := db.GetItem(td.Name, td.KeySchema, row(other)); !errors.Is(err, ErrNotOwner) {
		t.Errorf("read the row that was refused: %v", err)
	}
}

// mergingReplicator applies the writes of several callers as one entry, after
// another one that they do not know of.
type mergingReplicator struct {
	db    *DB
	first []byte
	wait  int

	mu      sync.Mutex
	pending [][]byte
	done    []chan error
}

func (*mergingReplicator) IsLeader() bool         { return true }
func (*mergingReplicator) LeaderHTTPAddr() string { return "" }

func (r *mergingReplicator) Replicate(repr []byte) error {
	done := make(chan error, 1)
	r.mu.Lock()
	r.pending, r.done = append(r.pending, repr), append(r.done, done)
	if len(r.pending) == r.wait {
		b := r.db.Batch()
		for _, p := range r.pending {
			one := r.db.Batch()
			_ = one.SetRepr(bytes.Clone(p))
			_ = b.Apply(one, nil)
			_ = one.Close()
		}
		err := r.db.ApplyCommittedBatch(r.first, nil)
		if err == nil {
			if err = r.db.ApplyCommittedBatch(b.Repr(), nil); err != nil {
				err = fmt.Errorf("fsm apply: %w", err)
			}
		}
		for _, d := range r.done {
			d <- err
		}
		_ = b.Close()
	}
	r.mu.Unlock()
	return <-done
}

func TestOnApply(t *testing.T) {
	db := openChangeLogTestDB(t)
	var one, several []string
	watch := func(calls *[]string) func([]KeyChange) {
		return func(changes []KeyChange) {
			var out []string
			for _, c := range changes {
				out = append(out, fmt.Sprintf("%s=%s", c.Key, c.Value))
			}
			*calls = append(*calls, strings.Join(out, " "))
		}
	}
	db.OnApply(watch(&one), []byte("cefas/watched"))
	db.OnApply(watch(&several), []byte("cefas/watched"), []byte("cefas/dir/"))
	apply := func(change func(b *pebbledb.Batch) error) {
		t.Helper()
		b := db.Batch()
		defer b.Close()
		requireLockTestSuccess(t, change(b))
		requireLockTestSuccess(t, db.ApplyCommittedBatch(b.Repr(), nil))
	}
	apply(func(b *pebbledb.Batch) error { return b.Set([]byte("cefas/other"), nil, nil) })
	apply(func(b *pebbledb.Batch) error { return b.Set([]byte("cefas/watched"), []byte("1"), nil) })
	apply(func(b *pebbledb.Batch) error {
		return errors.Join(b.Set([]byte("cefas/dir/a"), []byte("2"), nil), b.Set([]byte("cefas/dirt"), nil, nil), b.Delete([]byte("cefas/dir/b"), nil))
	})
	db.StoreReplacing()
	apply(func(b *pebbledb.Batch) error { return b.Set([]byte("cefas/watched"), []byte("3"), nil) }) // readers do not see it yet
	requireLockTestSuccess(t, db.StoreReplaced())
	if want := []string{"cefas/watched=1", ""}; !slices.Equal(one, want) {
		t.Errorf("one key: calls %q, want %q", one, want)
	}
	if want := []string{"cefas/watched=1", "cefas/dir/a=2 cefas/dir/b=", ""}; !slices.Equal(several, want) {
		t.Errorf("several prefixes: calls %q, want %q", several, want)
	}
}

// A read has seen all rows only if there was no load from its begin to its end.
func TestReadOverlapsALoad(t *testing.T) {
	db := openChangeLogTestDB(t)
	key := storage.KeyPrimary("rows", []byte("id"), nil)
	type moment struct {
		when  string
		state owned
		loads int // odd during a load
	}
	at := []moment{{"at first", db.own(), 0}}
	for range 2 {
		n := at[len(at)-1].loads
		db.StoreReplacing()
		at = append(at, moment{"during a load", db.own(), n + 1})
		requireLockTestSuccess(t, db.StoreReplaced())
		at = append(at, moment{"after a load", db.own(), n + 2})
	}
	for i, begin := range at {
		for _, end := range at[i:] {
			var want error
			if begin.loads%2 == 1 || begin.loads != end.loads {
				want = ErrLoading
			}
			db.owned.Store(&end.state)
			_, part := db.checkPart(begin.state, nil)
			_, some := db.checkPart(begin.state, &Part{Ranges: []placement.TokenRange{upperHalf}})
			for what, err := range map[string]error{"a partition": db.checkOwner(begin.state, key), "all rows": part, "some rows": some} {
				if !errors.Is(err, want) {
					t.Errorf("%s, from %s (%d) to %s (%d): error %v, want %v", what, begin.when, begin.loads, end.when, end.loads, err, want)
				}
			}
		}
	}
}

// While a snapshot replaces a store, every read finds what it looks for or says that the store
// is loading. A read can begin before the load, or end after it, or both: it must not say then
// that something does not exist.
func TestReadsDuringALoad(t *testing.T) {
	for _, class := range []string{types.StorageClassDisk, types.StorageClassMemory} {
		t.Run(class, func(t *testing.T) {
			db := openChangeLogTestDB(t)
			td := movableTable("rows", class)
			const rows = 8
			for i := range rows {
				requireLockTestSuccess(t, db.PutItemWith(td, movableRow(idIn(i%2 == 1, i), 0, 1), PutOptions{}))
			}
			id := idIn(false, 0)
			key, value := []byte("cefas/plain"), []byte("value")
			requireLockTestSuccess(t, db.Set(key, value))

			errMissing := errors.New("it does not find what is there")
			finds := func(found bool, err error) error {
				if err == nil && !found {
					return errMissing
				}
				return err
			}
			reads := map[string]func() error{
				"Get": func() error {
					got, err := db.Get(key)
					return finds(bytes.Equal(got, value), err)
				},
				"Has":      func() error { return finds(db.Has(key)) },
				"HasValue": func() error { return finds(db.HasValue(key, value)) },
				"Iter": func() error {
					it, err := db.Iter(key, append(key, 0))
					if err != nil {
						return err
					}
					defer it.Close()
					return finds(it.First(), it.Error())
				},
				"Snapshot": func() error {
					now, err := db.Snapshot()
					if err != nil {
						return err
					}
					defer now.Close()
					got, err := db.getFrom(now, key)
					return finds(bytes.Equal(got, value), err)
				},
			}
			for _, op := range ownedOps() {
				if !op.write && op.want == nil {
					reads[op.name] = func() error { return op.run(db, td, id) }
				}
			}
			reads["query"] = func() error {
				items, err := db.QueryByPK(td.Name, td.KeySchema, streamS(id), 0)
				return finds(len(items) == 1, err)
			}
			for _, read := range manyReads() {
				reads[read.name] = func() error {
					items, err := read.run(PartReader{db: db}, td)
					return finds(len(items) == rows, err)
				}
			}

			b := db.Raw().NewBatch()
			it, err := db.Raw().NewIter(nil)
			requireLockTestSuccess(t, err)
			for ok := it.First(); ok; ok = it.Next() {
				requireLockTestSuccess(t, b.Set(it.Key(), it.Value(), nil))
			}
			requireLockTestSuccess(t, errors.Join(it.Error(), it.Close()))
			snapshot := bytes.Clone(b.Repr())
			requireLockTestSuccess(t, b.Close())
			load := func(meanwhile func()) {
				db.StoreReplacing()
				requireLockTestSuccess(t, db.Raw().DeleteRange([]byte("cefas/"), []byte("cefas0"), pebbledb.NoSync))
				meanwhile()
				b := db.Raw().NewBatch()
				requireLockTestSuccess(t, errors.Join(b.SetRepr(bytes.Clone(snapshot)), b.Commit(pebbledb.NoSync), b.Close(), db.StoreReplaced()))
			}
			all := func(when string, want error) {
				for name, read := range reads {
					if err := read(); !errors.Is(err, want) {
						t.Errorf("%s, %s: error %v, want %v", name, when, err, want)
					}
				}
			}
			all("before", nil)
			load(func() { all("during the load", ErrLoading) })
			all("after the load", nil)

			var over atomic.Bool
			var wg sync.WaitGroup
			for name, read := range reads {
				for range runtime.GOMAXPROCS(0) { // so many that some have to wait in the middle of a read
					wg.Go(func() {
						for !over.Load() {
							if err := read(); err != nil && !errors.Is(err, ErrLoading) {
								t.Errorf("%s: %v", name, err)
								return
							}
						}
					})
				}
			}
			for begin := time.Now(); time.Since(begin) < 300*time.Millisecond; {
				load(func() {})
			}
			over.Store(true)
			wg.Wait()
			all("after all loads", nil)
		})
	}
}

// While a store gives half of its rows away, every read finds what it looks for or
// says that the row is on another shard. None of them says that it does not exist.
func TestReadsDuringAMove(t *testing.T) {
	for _, class := range []string{types.StorageClassDisk, types.StorageClassMemory} {
		t.Run(class, func(t *testing.T) {
			db := openChangeLogTestDB(t)
			td := movableTable("rows", class)
			const each = 40
			for i := range each {
				for _, upper := range []bool{false, true} {
					requireLockTestSuccess(t, db.PutItemWith(td, movableRow(idIn(upper, i), 0, 1), PutOptions{}))
				}
			}
			whole := Part{Ranges: []placement.TokenRange{{}}}
			lower := Part{Ranges: []placement.TokenRange{{End: 1 << 63}}}
			var stop atomic.Bool
			var wg sync.WaitGroup
			for _, op := range ownedOps() {
				if op.write || op.want != nil {
					continue
				}
				wg.Go(func() {
					for i := 0; !stop.Load(); i++ {
						for _, upper := range []bool{false, true} {
							id := idIn(upper, i%each)
							err := op.run(db, td, id)
							if op.name == "query" && err == nil {
								items, qerr := db.QueryByPK(td.Name, td.KeySchema, streamS(id), 0)
								if err = qerr; err == nil && len(items) != 1 {
									t.Errorf("query of %s: %d rows", id, len(items))
								}
							}
							if err != nil && !(upper && errors.Is(err, ErrNotOwner)) {
								t.Errorf("%s of %s: %v", op.name, id, err)
							}
						}
					}
				})
			}
			for _, read := range manyReads() {
				wg.Go(func() {
					for !stop.Load() {
						if items, err := read.run(db.Part(whole), td); err == nil && len(items) != 2*each || err != nil && !errors.Is(err, ErrNotOwner) {
							t.Errorf("%s: %d rows, %v; want %d", read.name, len(items), err, 2*each)
						}
						if items, err := read.run(db.Part(lower), td); err != nil || len(items) != each {
							t.Errorf("%s, lower half: %d rows, %v; want %d", read.name, len(items), err, each)
						}
					}
				})
			}
			time.Sleep(30 * time.Millisecond)
			requireLockTestSuccess(t, db.SetOwnership(ownsLowerHalf(t), 0))
			for i := range each { // one row at a time, to give the reads time
				id := idIn(true, i)
				token := storage.TokenForPK([]byte(id))
				if _, err := db.DropRange(context.Background(), MovedTable{TableDescriptor: td}, placement.TokenRange{Start: token, End: token + 1}); err != nil {
					t.Error(err)
				}
				time.Sleep(time.Millisecond)
			}
			stop.Store(true)
			wg.Wait()
		})
	}
}
