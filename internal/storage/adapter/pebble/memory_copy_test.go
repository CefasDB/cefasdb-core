package pebble

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

var memoryTD = types.TableDescriptor{
	Name:         "cache",
	StorageClass: types.StorageClassMemory,
	KeySchema:    types.KeySchema{PK: "id", SK: "seq"},
}

func memoryRow(id, seq, v string) types.Item {
	return types.Item{"id": streamS(id), "seq": streamS(seq), "v": streamS(v)}
}

// partition returns "seq=v" for every row of a partition, in key order.
func partition(t *testing.T, db *DB, id string) []string {
	t.Helper()
	items, err := db.QueryByPK(memoryTD.Name, memoryTD.KeySchema, streamS(id), 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, it := range items {
		out = append(out, it["seq"].S+"="+it["v"].S)
	}
	return out
}

func requirePartition(t *testing.T, db *DB, id string, want ...string) {
	t.Helper()
	if got := partition(t, db, id); !slices.Equal(got, want) {
		t.Fatalf("partition %s = %v, want %v", id, got, want)
	}
}

func TestMemoryTableAfterRestart(t *testing.T) {
	path := t.TempDir()
	db, err := Open(Options{Path: path})
	requireLockTestSuccess(t, err)
	for _, seq := range []string{"1", "2", "3"} {
		requireLockTestSuccess(t, db.PutItemWith(memoryTD, memoryRow("p", seq, "old"), PutOptions{}))
	}
	requireLockTestSuccess(t, db.Close())

	db = openChangeLogTestDBWithOptions(t, Options{Path: path})
	requirePartition(t, db, "p", "1=old", "2=old", "3=old")
	requireLockTestSuccess(t, db.PutItemWith(memoryTD, memoryRow("p", "4", "new"), PutOptions{}))
	if !db.memoryHasTable(memoryTD.Name) {
		t.Fatal("a write did not bring the table into memory")
	}
	requirePartition(t, db, "p", "1=old", "2=old", "3=old", "4=new")
	if all, err := db.ScanTable(memoryTD.Name, 0); err != nil || len(all) != 4 {
		t.Fatalf("scan: %d rows, %v", len(all), err)
	}
}

// TestMemoryCopyEqualsPebble runs every way of changing a table, in a random
// order, and compares the copy with Pebble after each one.
func TestMemoryCopyEqualsPebble(t *testing.T) {
	db := openChangeLogTestDBWithOptions(t, Options{Tuning: PebbleTuning{MemTableSizeBytes: 64 << 10}})
	rng := rand.New(rand.NewPCG(1, 2))
	step := 0
	row := func() types.Item {
		return memoryRow(fmt.Sprint(rng.IntN(3)), fmt.Sprint(rng.IntN(20)), fmt.Sprint(step))
	}
	key := func(it types.Item) types.Item { return types.Item{"id": it["id"], "seq": it["seq"]} }
	encoded := func(it types.Item) (k, v []byte) {
		v, err := storage.EncodeItem(it)
		requireLockTestSuccess(t, err)
		return storage.KeyPrimary(memoryTD.Name, []byte(it["id"].S), []byte(it["seq"].S)), v
	}
	// A batch without a descriptor, as a shard split or another replica sends it.
	raw := func(send func(repr []byte) error) error {
		b := db.Batch()
		defer b.Close()
		for range 3 {
			k, v := encoded(row())
			requireLockTestSuccess(t, b.Set(k, v, nil))
			k, _ = encoded(row())
			requireLockTestSuccess(t, b.Delete(k, nil))
		}
		requireLockTestSuccess(t, b.Set([]byte("cefas/t/cache/i/x"), []byte("not a row"), nil))
		requireLockTestSuccess(t, b.Set([]byte("cefas/t/cache2/p/x"), []byte("another table"), nil))
		if send == nil {
			return db.CommitBatch(b)
		}
		return send(b.Repr())
	}
	changeRange := func(change func(low, high []byte) error) error {
		return change(storage.PrefixPrimaryByPK(memoryTD.Name, []byte("1")))
	}
	refused := errors.New("refused")
	ops := map[string]func() error{
		"put":            func() error { return db.PutItemWith(memoryTD, row(), PutOptions{}) },
		"put, no class":  func() error { return db.PutItem(memoryTD.Name, memoryTD.KeySchema, row()) },
		"put, condition": func() error { return db.PutItemWith(memoryTD, row(), PutOptions{Condition: "attribute_exists(id)"}) },
		"put, check": func() error {
			_, err := db.PutItemFunc(memoryTD, row(), PutOptions{}, func(prior types.Item) error {
				if prior == nil {
					return refused
				}
				return nil
			})
			return err
		},
		"update": func() error {
			next := row()
			_, _, err := db.UpdateItemFunc(memoryTD, key(next), func(types.Item) (types.Item, error) { return next, nil })
			return err
		},
		"atomic update": func() error {
			_, err := db.AtomicUpdate(memoryTD, key(row()), AtomicOptions{Actions: []AtomicAction{
				{Kind: AtomicActionSet, Attribute: "v", Value: streamS(fmt.Sprint(step))},
			}})
			return err
		},
		"delete": func() error { return db.DeleteItemWith(memoryTD, key(row()), DeleteOptions{}) },
		"batch": func() error {
			return db.BatchWriteItem(memoryTD, []BatchOp{{Op: BatchOpPut, Item: row()}, {Op: BatchOpDelete, Key: key(memoryRow("3", "0", ""))}})
		},
		"batch, puts only": func() error { return db.BatchWriteItem(memoryTD, []BatchOp{{Op: BatchOpPut, Item: row()}}) },
		"large batch": func() error { // Pebble takes the contents of a batch over half a memtable
			var ops []BatchOp
			for i := range 20 {
				ops = append(ops, BatchOp{Op: BatchOpPut, Item: memoryRow("4", fmt.Sprint(i), strings.Repeat("x", 2000)+fmt.Sprint(step))})
			}
			return db.BatchWriteItem(memoryTD, ops)
		},
		"local batch": func() error { return db.BatchWriteItemLocal(memoryTD, []BatchOp{{Op: BatchOpPut, Item: row()}}) },
		"raw batch":   func() error { return raw(nil) },
		"raft entry":  func() error { return raw(db.ApplyCommittedBatch) },
		"delete a range": func() error {
			b := db.Batch()
			defer b.Close()
			requireLockTestSuccess(t, changeRange(func(low, high []byte) error { return b.DeleteRange(low, high, nil) }))
			return db.CommitBatch(b)
		},
		"single delete": func() error {
			b := db.Batch()
			defer b.Close()
			k, _ := encoded(row())
			requireLockTestSuccess(t, b.SingleDelete(k, nil))
			return db.CommitBatch(b)
		},
		"drop":   func() error { return db.DeleteTableData(memoryTD.Name) },
		"reload": func() error { db.ReloadMemoryTables(); return nil },
		"load":   func() error { return db.LoadMemoryTable(memoryTD.Name) },
	}
	names := slices.Sorted(maps.Keys(ops))
	loaded, large := 0, 0
	for ; step < 1500; step++ {
		name := names[rng.IntN(len(names))]
		if err := ops[name](); err != nil && !errors.Is(err, refused) && !errors.Is(err, storage.ErrConditionFailed) {
			t.Fatalf("step %d, %s: %v", step, name, err)
		}
		got := maps.Clone(db.memoryRows(memoryTD.Name))
		db.memMu.RUnlock()
		if got == nil {
			continue
		}
		loaded++
		want, err := db.readPrimaryRows(memoryTD.Name)
		requireLockTestSuccess(t, err)
		if !maps.EqualFunc(got, want, slices.Equal) {
			t.Fatalf("step %d, %s: the copy has %d rows, Pebble %d, or their values differ", step, name, len(got), len(want))
		}
		large = max(large, len(got))
	}
	if loaded < 500 || large < 20 {
		t.Fatalf("weak test: %d steps with a copy, %d rows at most", loaded, large)
	}
}

// TestMemoryCopyWithConcurrentLoads writes while the copy is rebuilt again
// and again. Each writer must read its own rows after every write.
func TestMemoryCopyWithConcurrentLoads(t *testing.T) {
	db := openChangeLogTestDBWithOptions(t, Options{KeyLocks: true})
	for i := range 2000 { // make a load slow enough to overlap writes
		requireLockTestSuccess(t, db.PutItem(memoryTD.Name, memoryTD.KeySchema, memoryRow("base", fmt.Sprintf("%04d", i), "x")))
	}
	stop := make(chan struct{})
	var background, writers sync.WaitGroup
	background.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				db.ReloadMemoryTables()
			}
		}
	})
	for w := range 6 {
		writers.Go(func() {
			id := fmt.Sprint("writer-", w)
			for i := range 300 {
				var err error
				want := []string{fmt.Sprint("a=", i), fmt.Sprint("b=", i)}
				if i%3 == 2 {
					want = want[:1]
					err = db.BatchWriteItem(memoryTD, []BatchOp{
						{Op: BatchOpPut, Item: memoryRow(id, "a", fmt.Sprint(i))},
						{Op: BatchOpDelete, Key: types.Item{"id": streamS(id), "seq": streamS("b")}},
					})
				} else {
					err = db.BatchWriteItem(memoryTD, []BatchOp{
						{Op: BatchOpPut, Item: memoryRow(id, "a", fmt.Sprint(i))},
						{Op: BatchOpPut, Item: memoryRow(id, "b", fmt.Sprint(i))},
					})
				}
				if err != nil {
					t.Error(err)
					return
				}
				items, err := db.QueryByPK(memoryTD.Name, memoryTD.KeySchema, streamS(id), 0)
				var got []string
				for _, it := range items {
					got = append(got, it["seq"].S+"="+it["v"].S)
				}
				if err != nil || !slices.Equal(got, want) {
					t.Errorf("%s wrote %v and read %v (%v)", id, want, got, err)
					return
				}
			}
		})
	}
	writers.Wait()
	close(stop)
	background.Wait()
}

// TestCommitDoesNotWaitForMemoryReaders holds the lock of a range read during
// a write. The write must finish, and the next read must see it.
func TestCommitDoesNotWaitForMemoryReaders(t *testing.T) {
	db := openChangeLogTestDBWithOptions(t, Options{})
	requireLockTestSuccess(t, db.PutItemWith(memoryTD, memoryRow("p", "1", "a"), PutOptions{}))
	db.memMu.RLock()
	written := make(chan error, 1)
	go func() {
		err := db.PutItemWith(memoryTD, memoryRow("p", "2", "b"), PutOptions{})
		written <- errors.Join(err, db.PutItem("other", memoryTD.KeySchema, memoryRow("p", "1", "a")))
	}()
	select {
	case err := <-written:
		db.memMu.RUnlock()
		requireLockTestSuccess(t, err)
	case <-time.After(10 * time.Second):
		db.memMu.RUnlock()
		t.Fatal("a commit waited for a reader")
	}
	requirePartition(t, db, "p", "1=a", "2=b")
}

// TestReloadAfterQueuedChange replaces a row under a change that no read has
// applied yet, as a Raft snapshot does. The older change must not win.
func TestReloadAfterQueuedChange(t *testing.T) {
	db := openChangeLogTestDBWithOptions(t, Options{})
	requireLockTestSuccess(t, db.PutItemWith(memoryTD, memoryRow("p", "1", "a"), PutOptions{}))
	db.memMu.RLock()
	err := db.PutItemWith(memoryTD, memoryRow("p", "1", "queued"), PutOptions{})
	db.memMu.RUnlock()
	requireLockTestSuccess(t, err)

	row, err := storage.EncodeItem(memoryRow("p", "1", "snapshot"))
	requireLockTestSuccess(t, err)
	requireLockTestSuccess(t, db.Raw().Set(storage.KeyPrimary(memoryTD.Name, []byte("p"), []byte("1")), row, nil))
	db.ReloadMemoryTables()
	requirePartition(t, db, "p", "1=snapshot")
}

// TestMemoryTableOnReplica applies Raft entries under a loaded copy, as on a
// replica that has answered ListTables.
func TestMemoryTableOnReplica(t *testing.T) {
	leader := openChangeLogTestDBWithOptions(t, Options{})
	replica := openChangeLogTestDBWithOptions(t, Options{})
	leader.AttachReplicator(&twoReplicas{leader: leader, replica: replica})
	put := func(seq, v string) {
		t.Helper()
		requireLockTestSuccess(t, leader.PutItemWith(memoryTD, memoryRow("p", seq, v), PutOptions{}))
	}
	put("1", "a")
	requireLockTestSuccess(t, replica.LoadMemoryTable(memoryTD.Name))
	put("1", "b")
	put("2", "c")
	requirePartition(t, replica, "p", "1=b", "2=c")
	requireLockTestSuccess(t, leader.DeleteItemWith(memoryTD, memoryRow("p", "1", ""), DeleteOptions{}))
	requirePartition(t, replica, "p", "2=c")

	// A table created again under the same name must not find the old rows.
	requireLockTestSuccess(t, leader.DeleteTableData(memoryTD.Name))
	requirePartition(t, replica, "p")
	disk := memoryTD
	disk.StorageClass = types.StorageClassDisk
	requireLockTestSuccess(t, leader.PutItemWith(disk, memoryRow("p", "9", "z"), PutOptions{}))
	requirePartition(t, replica, "p", "9=z")
}

type twoReplicas struct{ leader, replica *DB }

func (r *twoReplicas) Replicate(repr []byte) error {
	return errors.Join(r.leader.ApplyCommittedBatch(repr), r.replica.ApplyCommittedBatch(repr))
}
func (r *twoReplicas) IsLeader() bool                { return true }
func (r *twoReplicas) LeaderHTTPAddr() string        { return "" }
func (r *twoReplicas) Barrier(_ time.Duration) error { return nil }
