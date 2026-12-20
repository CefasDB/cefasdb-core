package pebble

import (
	"errors"
	"hash/maphash"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

func TestPrimaryKeyLocksConditionalPut(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			t.Parallel()
			checkConditionalPut(t, enabled)
		})
	}
}

func checkConditionalPut(t *testing.T, enabled bool) {
	t.Helper()
	const missingID = "attribute_not_exists(id)"
	db, err := Open(Options{Path: t.TempDir(), KeyLocks: enabled})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	td := types.TableDescriptor{Name: "conditions", KeySchema: types.KeySchema{PK: "id"}}
	start := make(chan struct{})
	results := make(chan error, 32)
	for i := range cap(results) {
		go func() { // One result per writer, all drained before closing the DB.
			<-start
			item := types.Item{"id": {T: types.AttrS, S: "claim"}, "v": {T: types.AttrS, S: strconv.Itoa(i)}}
			results <- db.PutItemWith(td, item, PutOptions{Condition: missingID})
		}()
	}
	close(start)
	winners := 0
	for range cap(results) {
		if err := <-results; err == nil {
			winners++
		} else if !errors.Is(err, storage.ErrConditionFailed) {
			t.Error(err)
		}
	}
	if winners != 1 {
		t.Fatalf("expected exactly one conditional write, got %d", winners)
	}
}

func TestPrimaryKeyLocksShareWaiters(t *testing.T) {
	t.Parallel()
	d := &DB{keyLocks: new(primaryLocks)}
	a, b := []byte("shared row"), []byte("another row")
	first := [][]byte{a, b, a}
	second := [][]byte{b, a}
	var wg sync.WaitGroup
	// The counter is protected only by the lock for a. A split between
	// batch and single writers (including during removal) is a data race.
	var counter int
	for i := range 12 {
		wg.Go(func() { // Finite workload, joined below.
			for range 100 {
				var unlock func()
				switch i % 4 {
				case 0:
					unlock = d.lockPrimaryKey(a).unlock
				case 1:
					unlock = d.lockPrimaryKeys(first)
				case 2:
					unlock = d.lockPrimaryKeys(second)
				case 3:
					unlock = d.lockPrimaryKeys([][]byte{a})
				}
				counter++
				unlock()
			}
		})
	}
	wg.Wait()
	if counter != 1200 {
		t.Fatalf("lost updates, got %d", counter)
	}
	for i := range d.keyLocks {
		if len(d.keyLocks[i].rows) != 0 {
			t.Fatalf("partition %d retained keys", i)
		}
	}
}

func TestPrimaryKeyLockPartitionCollision(t *testing.T) {
	t.Parallel()
	registry := new(primaryLocks)
	one := registry.acquire(1)
	two := registry.acquire(1 + uint64(len(registry)))
	registry.release(1, one)
	registry.release(1+uint64(len(registry)), two)
	if one == two {
		t.Fatal("distinct hashes shared the commit lock")
	}
}

func TestDisjointBatchesOverlapCommit(t *testing.T) {
	t.Parallel()
	db, err := Open(Options{Path: t.TempDir(), ChangeLogMode: ChangeLogModeStreamsOnly, KeyLocks: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	td := types.TableDescriptor{Name: "overlap", KeySchema: types.KeySchema{PK: "id"}}
	r := &blockedNativeCommit{db: db, first: make(chan struct{}), release: make(chan struct{})}
	db.AttachReplicator(r)
	first := writeDisjointBatch(db, td, "a")
	select {
	case <-r.first:
	case err := <-first:
		t.Fatalf("first batch bypassed the replication gate: %v", err)
	}
	second := writeDisjointBatch(db, td, "b")
	select {
	case err := <-second:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(2 * time.Second):
		t.Error("disjoint batch queued behind a stalled commit")
		close(r.release)
		if err := errors.Join(<-second, <-first); err != nil {
			t.Error(err)
		}
		return
	}
	close(r.release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
}

func writeDisjointBatch(db *DB, td types.TableDescriptor, prefix string) <-chan error {
	ops := make([]BatchOp, 500)
	for i := range ops {
		item := types.Item{"id": {T: types.AttrS, S: prefix + strconv.Itoa(i)}}
		ops[i] = BatchOp{Op: BatchOpPut, Item: item}
	}
	result := make(chan error, 1)
	go func() { // Joined after releasing the stalled replication call below.
		result <- db.BatchWriteItem(td, ops)
	}()
	return result
}

// A checked batch must exclude writers of a condition-only key until
// commit, even when none of its mutations target that key.
func TestPrimaryKeyLocksCoverBatchChecks(t *testing.T) {
	t.Parallel()
	db, err := Open(Options{Path: t.TempDir(), KeyLocks: true, ChangeLogMode: ChangeLogModeStreamsOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	td := types.TableDescriptor{Name: "checks", KeySchema: types.KeySchema{PK: "id"}}
	key := types.Item{"id": {T: types.AttrS, S: "condition"}}
	item := types.Item{"id": {T: types.AttrS, S: "target"}}
	ops := []BatchOp{{Op: BatchOpPut, Item: item}}
	checks := []BatchCheck{{Key: key, Index: 2, Condition: "attribute_not_exists(id)"}}
	r := &blockedNativeCommit{db: db, first: make(chan struct{}), release: make(chan struct{})}
	db.AttachReplicator(r)
	done := make(chan error, 1)
	go func() { // Joined after releasing the commit gate below.
		done <- db.BatchWriteItemCheckedCtx(t.Context(), td, ops, checks)
	}()
	select {
	case err := <-done:
		t.Fatalf("batch skipped replication: %v", err)
	case <-r.first:
	}
	checkKeyHeld(t, db, td.Name, "condition")
	checkKeyHeld(t, db, td.Name, "target")
	close(r.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	_, _, err = db.UpdateItemFunc(td, key, func(types.Item) (types.Item, error) {
		checkKeyHeld(t, db, td.Name, "condition")
		return key, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	err = db.BatchWriteItemCheckedCtx(t.Context(), td, ops, checks)
	var failed *storage.ConditionFailedAt
	if !errors.As(err, &failed) || failed.Index != 2 {
		t.Fatalf("expected check 2 to fail, got %v", err)
	}
	_, err = db.DeleteItemFunc(td, key, func(types.Item) error {
		checkKeyHeld(t, db, td.Name, "condition")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Inspect during a paused operation so the test needs no timing assumptions.
func checkKeyHeld(t *testing.T, db *DB, table, pk string) {
	t.Helper()
	id := maphash.Bytes(atomicSeed, storage.KeyPrimary(table, []byte(pk), nil))
	part := &db.keyLocks[id%uint64(len(db.keyLocks))]
	part.mu.Lock()
	row := part.rows[id]
	part.mu.Unlock()
	if row == nil {
		t.Errorf("no guard for %q", pk)
	} else if row.mu.TryLock() {
		row.mu.Unlock()
		t.Errorf("guard released early for %q", pk)
	}
}
