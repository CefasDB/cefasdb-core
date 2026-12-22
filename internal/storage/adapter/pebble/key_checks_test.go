package pebble_test

import (
	"errors"
	"testing"

	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

var followupKS = types.KeySchema{PK: "tenant", SK: "sk"}

func mustPut(t *testing.T, db *pebble.DB, td types.TableDescriptor, item types.Item) {
	t.Helper()
	if err := db.PutItemWith(td, item, pebble.PutOptions{}); err != nil {
		t.Fatalf("put %v: %v", item, err)
	}
}

// AtomicUpdate cannot change a key attribute: the item would stay under
// its storage key while its key attribute names another partition.
func TestAtomicUpdateRefusesKeyAttributes(t *testing.T) {
	forceCollisions(t, "first", "second")
	td := types.TableDescriptor{Name: "plain", KeySchema: followupKS}
	db := openTestDB(t)
	for _, attr := range []string{"tenant", "sk"} {
		_, err := db.AtomicUpdate(td, types.Item{"tenant": sAttr("second"), "sk": sAttr("9")}, pebble.AtomicOptions{
			Actions: []pebble.AtomicAction{
				{Kind: pebble.AtomicActionSet, Attribute: attr, Value: sAttr("first")},
				{Kind: pebble.AtomicActionSet, Attribute: "data", Value: sAttr("changed")},
			},
		})
		if !errors.Is(err, pebble.ErrAtomicUnsupported) {
			t.Fatalf("AtomicUpdate SET %s: err = %v, want ErrAtomicUnsupported", attr, err)
		}
	}
	if _, err := db.GetItem(td.Name, td.KeySchema, types.Item{"tenant": sAttr("first"), "sk": sAttr("9")}); !errors.Is(err, types.ErrItemNotFound) {
		t.Fatalf("first GetItem err = %v, want ErrItemNotFound", err)
	}
	items, err := db.QueryByPK(td.Name, td.KeySchema, sAttr("first"), 0)
	if err != nil || len(items) != 0 {
		t.Fatalf("first QueryByPK = %v, %v; want no items", items, err)
	}
	// Other attributes are still updated.
	if _, err := db.AtomicUpdate(td, types.Item{"tenant": sAttr("first"), "sk": sAttr("9")}, pebble.AtomicOptions{
		Actions: []pebble.AtomicAction{{Kind: pebble.AtomicActionSet, Attribute: "data", Value: sAttr("own")}},
	}); err != nil {
		t.Fatalf("AtomicUpdate of a non-key attribute: %v", err)
	}
}

// The AtomicUpdate replay cache answers only the partition key that wrote
// the entry, and only after the row is known to be that key's.
func TestAtomicReplayCacheIsPerPartitionKey(t *testing.T) {
	forceCollisions(t, "first", "second")
	td := types.TableDescriptor{Name: "plain", KeySchema: followupKS}
	db := openTestDB(t)
	mustPut(t, db, td, types.Item{"tenant": sAttr("first"), "sk": sAttr("1"), "payload": sAttr("first-data")})
	add := []pebble.AtomicAction{{Kind: pebble.AtomicActionAddReturn, Attribute: "n", Value: nAttr("1")}}
	first, err := db.AtomicUpdate(td, types.Item{"tenant": sAttr("first"), "sk": sAttr("1")}, pebble.AtomicOptions{RequestID: "order-42", Actions: add})
	if err != nil {
		t.Fatal(err)
	}
	res, err := db.AtomicUpdate(td, types.Item{"tenant": sAttr("second"), "sk": sAttr("1")}, pebble.AtomicOptions{RequestID: "order-42", Actions: add})
	if !errors.Is(err, storage.ErrKeyCollision) {
		t.Fatalf("second AtomicUpdate = %+v, %v; want ErrKeyCollision", res.Item, err)
	}
	if res.Item != nil {
		t.Fatalf("second got an item back: %+v", res.Item)
	}
	// The owner's retry is still answered from the cache, not applied twice.
	again, err := db.AtomicUpdate(td, types.Item{"tenant": sAttr("first"), "sk": sAttr("1")}, pebble.AtomicOptions{RequestID: "order-42", Actions: add})
	if err != nil {
		t.Fatal(err)
	}
	if again.Item["n"].N != first.Item["n"].N || again.Item["n"].N != "1" {
		t.Fatalf("retry n = %q, first n = %q; want both 1", again.Item["n"].N, first.Item["n"].N)
	}
}

// The storage key is built from untyped bytes, so the string "1", the
// number 1 and the binary "1" share it. The type is part of the check.
func TestPartitionKeyTypeIsChecked(t *testing.T) {
	for _, name := range []string{"plain", "indexed"} {
		t.Run(name, func(t *testing.T) {
			td := collisionTables()[name]
			db := openTestDB(t)
			mustPut(t, db, td, types.Item{"tenant": sAttr("1"), "sk": sAttr("x"), "kind": sAttr("k"), "payload": sAttr("s")})
			for _, other := range []types.AttributeValue{nAttr("1"), {T: types.AttrB, B: []byte("1")}} {
				key := types.Item{"tenant": other, "sk": sAttr("x")}
				if got, err := db.GetItem(td.Name, td.KeySchema, key); !errors.Is(err, types.ErrItemNotFound) {
					t.Fatalf("GetItem(%v) = %v, %v; want ErrItemNotFound", other, got, err)
				}
				if got, err := db.BatchGetItem(td.Name, td.KeySchema, []types.Item{key}); err != nil || len(got) != 1 || len(got[0]) != 0 {
					t.Fatalf("BatchGetItem(%v) = %v, %v; want one empty slot", other, got, err)
				}
				if items, err := db.QueryByPK(td.Name, td.KeySchema, other, 0); err != nil || len(items) != 0 {
					t.Fatalf("QueryByPK(%v) = %v, %v; want none", other, items, err)
				}
				err := db.PutItemWith(td, types.Item{"tenant": other, "sk": sAttr("x"), "kind": sAttr("k")}, pebble.PutOptions{})
				if !errors.Is(err, storage.ErrKeyCollision) {
					t.Fatalf("PutItem(%v) err = %v, want ErrKeyCollision", other, err)
				}
				if err := db.DeleteItemWith(td, key, pebble.DeleteOptions{}); !errors.Is(err, storage.ErrKeyCollision) {
					t.Fatalf("DeleteItem(%v) err = %v, want ErrKeyCollision", other, err)
				}
				if _, _, err := db.UpdateItemFunc(td, key, func(types.Item) (types.Item, error) {
					return types.Item{"tenant": other, "sk": sAttr("x")}, nil
				}); !errors.Is(err, storage.ErrKeyCollision) {
					t.Fatalf("UpdateItemFunc(%v) err = %v, want ErrKeyCollision", other, err)
				}
			}
			got, err := db.GetItem(td.Name, td.KeySchema, types.Item{"tenant": sAttr("1"), "sk": sAttr("x")})
			if err != nil || got["payload"].S != "s" {
				t.Fatalf("own item = %v, %v; want it unchanged", got, err)
			}
		})
	}
}

// UpdateItemFunc refuses an item whose key changed type only.
func TestUpdateItemFuncKeepsKeyTypes(t *testing.T) {
	td := types.TableDescriptor{Name: "plain", KeySchema: followupKS}
	db := openTestDB(t)
	mustPut(t, db, td, types.Item{"tenant": sAttr("1"), "sk": sAttr("x")})
	_, _, err := db.UpdateItemFunc(td, types.Item{"tenant": sAttr("1"), "sk": sAttr("x")}, func(types.Item) (types.Item, error) {
		return types.Item{"tenant": nAttr("1"), "sk": sAttr("x")}, nil
	})
	if err == nil {
		t.Fatal("UpdateItemFunc changed the partition key type")
	}
}

// DeleteTableData removes a table's rows and index entries and nothing of
// another table; a name with '/' is refused.
func TestDeleteTableData(t *testing.T) {
	db := openTestDB(t)
	a := types.TableDescriptor{Name: "a", KeySchema: followupKS, GSIs: []types.GSIDescriptor{{Name: "g", KeySchema: types.KeySchema{PK: "kind"}}}}
	ab := types.TableDescriptor{Name: "ab", KeySchema: followupKS}
	mustPut(t, db, a, types.Item{"tenant": sAttr("t"), "sk": sAttr("1"), "kind": sAttr("k")})
	mustPut(t, db, ab, types.Item{"tenant": sAttr("t"), "sk": sAttr("1")})
	if has, err := db.TableHasData("a"); err != nil || !has {
		t.Fatalf("TableHasData(a) = %v, %v; want true", has, err)
	}
	if err := db.DeleteTableData("a"); err != nil {
		t.Fatal(err)
	}
	if has, err := db.TableHasData("a"); err != nil || has {
		t.Fatalf("TableHasData(a) after delete = %v, %v; want false", has, err)
	}
	if _, err := db.GetItem("ab", followupKS, types.Item{"tenant": sAttr("t"), "sk": sAttr("1")}); err != nil {
		t.Fatalf("row of table ab: %v", err)
	}
	if err := db.DeleteTableData("a/p"); err == nil {
		t.Fatal("DeleteTableData accepted a name with '/'")
	}
}

// A replay entry outlives the item it answered. After the owner deletes
// the item, a colliding key finds the slot empty; the cache must still
// not answer it with the owner's result.
func TestAtomicReplayCacheAfterDelete(t *testing.T) {
	forceCollisions(t, "first", "second")
	td := types.TableDescriptor{Name: "plain", KeySchema: followupKS}
	db := openTestDB(t)
	mustPut(t, db, td, types.Item{"tenant": sAttr("first"), "sk": sAttr("1"), "payload": sAttr("first-data")})
	add := []pebble.AtomicAction{{Kind: pebble.AtomicActionAddReturn, Attribute: "n", Value: nAttr("1")}}
	if _, err := db.AtomicUpdate(td, types.Item{"tenant": sAttr("first"), "sk": sAttr("1")}, pebble.AtomicOptions{RequestID: "order-42", Actions: add}); err != nil {
		t.Fatal(err)
	}
	if err := db.DeleteItemWith(td, types.Item{"tenant": sAttr("first"), "sk": sAttr("1")}, pebble.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	res, err := db.AtomicUpdate(td, types.Item{"tenant": sAttr("second"), "sk": sAttr("1")}, pebble.AtomicOptions{RequestID: "order-42", Actions: add})
	if err != nil {
		t.Fatal(err)
	}
	if res.Item["payload"].S != "" || res.Item["tenant"].S != "second" {
		t.Fatalf("second got %+v; want its own new item", res.Item)
	}
}

// UpdateItemFunc refuses a sort key that changed type only, and a new item
// whose partition key has another type than the key asked for.
func TestUpdateItemFuncKeepsSortKeyAndNewKeyTypes(t *testing.T) {
	td := types.TableDescriptor{Name: "plain", KeySchema: followupKS}
	db := openTestDB(t)
	mustPut(t, db, td, types.Item{"tenant": sAttr("t"), "sk": sAttr("x")})
	if _, _, err := db.UpdateItemFunc(td, types.Item{"tenant": sAttr("t"), "sk": sAttr("x")}, func(types.Item) (types.Item, error) {
		return types.Item{"tenant": sAttr("t"), "sk": {T: types.AttrB, B: []byte("x")}}, nil
	}); err == nil {
		t.Fatal("UpdateItemFunc changed the sort key type")
	}
	if _, _, err := db.UpdateItemFunc(td, types.Item{"tenant": sAttr("2"), "sk": sAttr("x")}, func(types.Item) (types.Item, error) {
		return types.Item{"tenant": nAttr("2"), "sk": sAttr("x")}, nil
	}); err == nil {
		t.Fatal("UpdateItemFunc created an item with another partition key type")
	}
}

// One batch cannot write the string "1" and the number 1 to one key.
func TestBatchClaimsAreTyped(t *testing.T) {
	td := collisionTables()["indexed"]
	db := openTestDB(t)
	err := db.BatchWriteItem(td, []pebble.BatchOp{
		{Op: pebble.BatchOpPut, Item: types.Item{"tenant": sAttr("1"), "sk": sAttr("x"), "kind": sAttr("k")}},
		{Op: pebble.BatchOpPut, Item: types.Item{"tenant": nAttr("1"), "sk": sAttr("x"), "kind": sAttr("k")}},
	})
	if !errors.Is(err, storage.ErrKeyCollision) {
		t.Fatalf("batch err = %v, want ErrKeyCollision", err)
	}
}
