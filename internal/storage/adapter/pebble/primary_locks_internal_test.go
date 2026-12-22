package pebble

import (
	"errors"
	"hash/maphash"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/testutil/wait"
	"github.com/CefasDb/cefasdb/pkg/types"
)

const missingID = "attribute_not_exists(id)"

func requireLockTestSuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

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
	db := openChangeLogTestDBWithOptions(t, Options{KeyLocks: enabled})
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
	db := openChangeLogTestDBWithOptions(t, Options{ChangeLogMode: ChangeLogModeStreamsOnly, KeyLocks: true})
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
	db := openChangeLogTestDBWithOptions(t, Options{KeyLocks: true, ChangeLogMode: ChangeLogModeStreamsOnly})
	td := types.TableDescriptor{Name: "checks", KeySchema: types.KeySchema{PK: "id"}}
	key := types.Item{"id": streamS("condition")}
	item := types.Item{"id": streamS("target")}
	ops := []BatchOp{{Op: BatchOpPut, Item: item}}
	checks := []BatchCheck{{Key: key, Index: 2, Condition: missingID}}
	r := &blockedNativeCommit{db: db, first: make(chan struct{}), release: make(chan struct{})}
	db.AttachReplicator(r)
	done := make(chan error, 1)
	go func() { done <- db.BatchWriteItemCheckedCtx(t.Context(), td, ops, checks) }()
	select {
	case err := <-done:
		t.Fatalf("batch skipped replication: %v", err)
	case <-r.first:
	}
	checkKeyHeld(t, db, td.Name, "condition")
	checkKeyHeld(t, db, td.Name, "target")
	close(r.release)
	requireLockTestSuccess(t, <-done)
	_, _, err := db.UpdateItemFunc(td, key, func(types.Item) (types.Item, error) {
		checkKeyHeld(t, db, td.Name, "condition")
		return key, nil
	})
	requireLockTestSuccess(t, err)
	err = db.BatchWriteItemCheckedCtx(t.Context(), td, ops, checks)
	var failed *storage.ConditionFailedAt
	if !errors.As(err, &failed) || failed.Index != 2 {
		t.Fatalf("expected check 2 to fail, got %v", err)
	}
	_, err = db.DeleteItemFunc(td, key, func(types.Item) error {
		checkKeyHeld(t, db, td.Name, "condition")
		return nil
	})
	requireLockTestSuccess(t, err)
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

func TestPrimaryKeyLocksMemoryCommit(t *testing.T) {
	t.Parallel()
	db := openChangeLogTestDBWithOptions(t, Options{KeyLocks: true, ChangeLogMode: ChangeLogModeStreamsOnly})
	td := types.TableDescriptor{
		Name: "cache", StorageClass: types.StorageClassMemory,
		KeySchema: types.KeySchema{PK: "id", SK: "seq"},
	}
	row := func(id, seq string) types.Item { return types.Item{"id": streamS(id), "seq": streamS(seq)} }
	a, b, c := row("p", "1"), row("p", "2"), row("q", "1")
	requireLockTestSuccess(t, db.PutItem(td.Name, td.KeySchema, a))
	requireLockTestSuccess(t, db.LoadMemoryTable(td.Name))
	requireLockTestSuccess(t, db.BatchWriteItem(td, []BatchOp{{Op: BatchOpPut, Item: b}, {Op: BatchOpPut, Item: c}}))
	// A failed check must publish neither the delete nor the new value.
	changed := row("p", "2")
	changed["value"] = streamS("updated")
	ops := []BatchOp{{Op: BatchOpDelete, Key: a}, {Op: BatchOpPut, Item: changed}}
	checks := []BatchCheck{{Key: c, Condition: missingID}}
	if err := db.BatchWriteItemCheckedCtx(t.Context(), td, ops, checks); !errors.Is(err, storage.ErrConditionFailed) {
		t.Fatalf("check: %v", err)
	}
	got, err := db.QueryByPK(td.Name, td.KeySchema, streamS("p"), 0)
	if err != nil || !reflect.DeepEqual(got, []types.Item{a, b}) {
		t.Fatalf("uncommitted change: %v %v", got, err)
	}
	requireLockTestSuccess(t, db.BatchWriteItem(td, ops))
	got, err = db.BatchGetItem(td.Name, td.KeySchema, []types.Item{a, b, c})
	if err != nil || !reflect.DeepEqual(got, []types.Item{nil, changed, c}) {
		t.Fatalf("committed batch: %v %v", got, err)
	}
	got, err = db.ScanTable(td.Name, 1)
	if err != nil || len(got) != 1 || (!reflect.DeepEqual(got[0], changed) && !reflect.DeepEqual(got[0], c)) {
		t.Fatalf("limited scan: %v %v", got, err)
	}
	checkMemoryDeletion(t, db, td)
}

func checkMemoryDeletion(t *testing.T, db *DB, td types.TableDescriptor) {
	t.Helper()
	// A visitor can remove rows without deadlocking the memory snapshot.
	var seen string
	err := db.ScanTableWith(td.Name, func(item types.Item) bool {
		seen += item["id"].S
		if err := db.DeleteItemWith(td, item, DeleteOptions{}); err != nil {
			t.Error(err)
		}
		return true
	})
	if err != nil || (seen != "pq" && seen != "qp") || db.MemoryTableFootprint(td.Name) != 0 {
		t.Fatalf("after deletion: %q %v", seen, err)
	}
}

func TestPrimaryKeyLocksAtomicRetry(t *testing.T) {
	t.Parallel()
	db := openChangeLogTestDBWithOptions(t, Options{KeyLocks: true})
	td := types.TableDescriptor{
		Name: "atomic", StorageClass: types.StorageClassMemory,
		KeySchema: types.KeySchema{PK: "id"},
	}
	key := types.Item{"id": streamS("account")}
	apply := func(expr string) AtomicAction {
		return AtomicAction{Kind: AtomicActionApply, Attribute: "amount", Expression: expr}
	}
	// All errors occur under the guard, after an earlier action. None
	// may leak the guard, commit the increment or consume the request ID.
	incr := AtomicAction{Kind: AtomicActionAddReturn, Attribute: "amount", Value: streamN("1")}
	for _, expr := range []string{
		"", ".", "1.2.3", "(1", "(1/0)", "bad(", "max(1", "max(1)", "min()",
		"clamp(2,3,0)", "clamp(1)", "1 +", "1 *", "-", "missing", "id", "unknown(1)", ")", "1 2", "1@",
	} {
		opts := AtomicOptions{RequestID: "retry", Actions: []AtomicAction{incr, apply(expr)}}
		if _, err := db.AtomicUpdate(td, key, opts); err == nil {
			t.Fatalf("accepted %q", expr)
		}
	}
	if _, err := db.GetItem(td.Name, td.KeySchema, key); !errors.Is(err, types.ErrItemNotFound) {
		t.Fatalf("partial commit: %v", err)
	}
	opts := AtomicOptions{RequestID: "retry", Actions: []AtomicAction{
		incr,
		apply("max(-3,+2,amount)"), apply("min(5,amount,3)"), apply("clamp(-amount,0,4)"),
		apply("clamp(5,0,4)"), apply("(amount*3-1)/2"),
	}}
	checkAtomicRetries(t, func() (AtomicResult, error) { return db.AtomicUpdate(td, key, opts) })
	item, err := db.GetItemByKeyBytes(td.Name, []byte("account"), nil)
	if err != nil || item["amount"].N != "5.5" {
		t.Fatalf("atomic retry: %v %v", item, err)
	}
}

func checkAtomicRetries(t *testing.T, update func() (AtomicResult, error)) {
	t.Helper()
	want := []types.AttributeValue{streamN("1"), streamN("2"), streamN("2"), streamN("0"), streamN("4"), streamN("5.5")}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			res, err := update()
			if err != nil || !res.Created || !reflect.DeepEqual(res.Returned, want) {
				t.Errorf("unexpected result: %+v %v", res, err)
				return
			}
			res.Item["amount"] = streamN("0")
			res.Returned[0] = streamN("0")
		})
	}
	wg.Wait()
}

func TestPrimaryKeyLocksPressure(t *testing.T) {
	t.Parallel()
	db := openChangeLogTestDBWithOptions(t, Options{KeyLocks: true, Backpressure: BackpressureOptions{
		Enabled: true, CriticalReadAmp: 1, RejectOnCritical: true, CriticalDelay: time.Microsecond,
	}})
	td := types.TableDescriptor{Name: "pressure", KeySchema: types.KeySchema{PK: "id"}}
	key := types.Item{"id": streamS("a")}
	requireLockTestSuccess(t, db.PutItemWith(td, key, PutOptions{}))
	requireLockTestSuccess(t, db.Raw().Flush())
	if p := db.WritePressure(); p.State != PressureCritical || p.Reason != "read_amp" {
		t.Fatalf("expected critical pressure after flush: %+v", p)
	}
	_, atomicErr := db.AtomicUpdate(td, key, AtomicOptions{})
	_, _, updateErr := db.UpdateItemFunc(td, key, nil)
	_, deleteErr := db.DeleteItemFunc(td, key, nil)
	for _, err := range []error{
		atomicErr, updateErr, deleteErr, db.PutItemWith(td, key, PutOptions{}),
		db.BatchWriteItem(td, []BatchOp{{Op: BatchOpDelete, Key: key}}), db.DeleteItemWith(td, key, DeleteOptions{}),
	} {
		if !errors.Is(err, ErrThrottled) {
			t.Errorf("expected throttling, got %v", err)
		}
	}
	if _, err := db.GetItem(td.Name, td.KeySchema, key); err != nil {
		t.Fatalf("lost row during throttling: %v", err)
	}
}

func TestPrimaryKeyLocksStreamRetry(t *testing.T) {
	t.Parallel()
	db := openChangeLogTestDBWithOptions(t, Options{KeyLocks: true})
	td := streamTestTable()
	key := types.Item{"id": streamS("a")}
	const field = "payload"
	payload := types.AttributeValue{T: types.AttrM, M: types.Item{
		"parts": {T: types.AttrL, L: []types.AttributeValue{{T: types.AttrBS, BS: [][]byte{{1, 2}}}}},
	}}
	set := AtomicAction{Kind: AtomicActionSet, Attribute: field, Value: payload}
	opts := AtomicOptions{RequestID: "once", Actions: []AtomicAction{set}}
	first, err := db.AtomicUpdate(td, key, opts)
	requireLockTestSuccess(t, err)
	// Neither the dedup cache nor the published stream may alias a caller's result.
	first.Returned[0].M["parts"].L[0].BS[0][0] = 9
	retry, err := db.AtomicUpdate(td, key, opts)
	requireLockTestSuccess(t, err)
	if retry.Item[field].M["parts"].L[0].BS[0][0] != 1 {
		t.Fatalf("replayed image: %+v %v", retry, err)
	}
	requireLockTestSuccess(t, db.BatchWriteItem(td, []BatchOp{{Op: BatchOpDelete, Key: key}}))
	records, err := db.changeRecordsAfter(td.Name, 0, 0, 0)
	if err != nil || len(records) != 2 || records[0].EventName != ChangeEventInsert ||
		records[1].EventName != ChangeEventRemove {
		t.Fatalf("expected one insert and one removal: %+v %v", records, err)
	}
	for _, image := range []types.Item{records[0].NewItem, records[1].OldItem} {
		if image[field].M["parts"].L[0].BS[0][0] != 1 {
			t.Fatalf("unexpected stream image: %+v", image)
		}
	}
}

func TestPrimaryKeyLocksTTLRefresh(t *testing.T) {
	t.Parallel()
	db := openChangeLogTestDBWithOptions(t, Options{KeyLocks: true})
	td := streamTestTable()
	td.TTLAttribute, td.StorageClass = "renewAt", types.StorageClassMemory
	for _, id := range []string{"renew", "remove"} {
		if err := db.PutItemWith(td, types.Item{"id": streamS(id), td.TTLAttribute: streamN("1")}, PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	key := types.Item{"id": streamS("renew")}
	r := NewReaper(db, streamCatalog{tables: []types.TableDescriptor{td}}, nil, ReaperConfig{Interval: time.Millisecond})
	_, _, err := db.UpdateItemFunc(td, key, func(types.Item) (types.Item, error) {
		// Force the reaper to pick the old pointer before the renewal commits.
		done := make(chan struct{})
		go func() {
			defer close(done)
			r.Run(t.Context())
		}()
		t.Cleanup(func() {
			r.Stop()
			<-done
		})
		id := maphash.Bytes(atomicSeed, storage.KeyPrimary(td.Name, []byte("renew"), nil))
		part := &db.keyLocks[id%uint64(len(db.keyLocks))]
		wait.Eventually(t, func() bool {
			part.mu.Lock()
			defer part.mu.Unlock()
			return part.rows[id] != nil && part.rows[id].refs == 2
		}, 5*time.Second, time.Millisecond, "reaper did not wait for the primary key")
		return key, nil
	})
	requireLockTestSuccess(t, err)
	wait.Eventually(t, func() bool { return db.TTLStatus().Sweeps > 0 },
		5*time.Second, time.Millisecond, "TTL sweep stalled")
	rows, err := db.ScanTable(td.Name, 0)
	if err != nil || len(rows) != 1 || rows[0]["id"].S != "renew" || db.TTLStatus().Deleted != 1 {
		t.Fatalf("TTL sweep after renewal: %v %v %+v", rows, err, db.TTLStatus())
	}
}
