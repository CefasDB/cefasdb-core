package pebble_test

import (
	"errors"
	"testing"

	"github.com/cespare/xxhash/v2"

	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// forceCollisions makes the storage partition hash of every listed value
// the same, so those partition keys share one pk_hash8 bucket.
func forceCollisions(t *testing.T, values ...string) {
	t.Helper()
	colliding := make(map[string]bool, len(values))
	for _, v := range values {
		colliding[v] = true
	}
	restore := storage.SetPKHashForTesting(func(b []byte) uint64 {
		if colliding[string(b)] {
			return 7
		}
		return xxhash.Sum64(b)
	})
	t.Cleanup(restore)
}

func collisionTables() map[string]types.TableDescriptor {
	ks := types.KeySchema{PK: "tenant", SK: "sk"}
	return map[string]types.TableDescriptor{
		// No secondary structures: puts take the skip-prior fast path.
		"plain": {Name: "plain", KeySchema: ks},
		// A GSI forces the prior-read path.
		"indexed": {Name: "indexed", KeySchema: ks, GSIs: []types.GSIDescriptor{{
			Name: "by_kind", KeySchema: types.KeySchema{PK: "kind", SK: "sk"},
		}}},
	}
}

func victimItem() types.Item {
	return types.Item{"tenant": sAttr("victim"), "sk": sAttr("1"), "kind": sAttr("secret"), "data": sAttr("victim-data")}
}

func attackerKey() types.Item {
	return types.Item{"tenant": sAttr("attacker"), "sk": sAttr("1")}
}

func requireVictimIntact(t *testing.T, db *pebble.DB, td types.TableDescriptor) {
	t.Helper()
	got, err := db.GetItem(td.Name, td.KeySchema, types.Item{"tenant": sAttr("victim"), "sk": sAttr("1")})
	if err != nil {
		t.Fatalf("victim read: %v", err)
	}
	if got["data"].S != "victim-data" || got["tenant"].S != "victim" {
		t.Fatalf("victim item changed: %+v", got)
	}
}

func TestCollisionReadsDoNotCrossPartitions(t *testing.T) {
	forceCollisions(t, "victim", "attacker")
	for name, td := range collisionTables() {
		t.Run(name, func(t *testing.T) {
			db := openTestDB(t)
			if err := db.PutItemWith(td, victimItem(), pebble.PutOptions{}); err != nil {
				t.Fatalf("put victim: %v", err)
			}
			if _, err := db.GetItem(td.Name, td.KeySchema, attackerKey()); !errors.Is(err, types.ErrItemNotFound) {
				t.Fatalf("GetItem(attacker) err = %v, want ErrItemNotFound", err)
			}
			raw, err := db.GetEncodedItemForKeyCtx(t.Context(), td.Name, td.KeySchema, types.AttrS, []byte("attacker"), []byte("1"))
			if !errors.Is(err, types.ErrItemNotFound) {
				t.Fatalf("GetEncodedItemForKeyCtx(attacker) = %q, %v; want ErrItemNotFound", raw, err)
			}
			got, err := db.BatchGetItem(td.Name, td.KeySchema, []types.Item{attackerKey()})
			if err != nil || got[0] != nil {
				t.Fatalf("BatchGetItem(attacker) = %+v, %v; want nil entry", got, err)
			}
		})
	}
}

func TestCollisionWritesRefuseOtherPartition(t *testing.T) {
	forceCollisions(t, "victim", "attacker")
	attackerItem := types.Item{"tenant": sAttr("attacker"), "sk": sAttr("1"), "kind": sAttr("secret"), "data": sAttr("overwritten")}
	for name, td := range collisionTables() {
		t.Run(name, func(t *testing.T) {
			db := openTestDB(t)
			if err := db.PutItemWith(td, victimItem(), pebble.PutOptions{}); err != nil {
				t.Fatalf("put victim: %v", err)
			}
			if err := db.PutItemWith(td, attackerItem, pebble.PutOptions{}); !errors.Is(err, storage.ErrKeyCollision) {
				t.Fatalf("PutItemWith(attacker) err = %v, want ErrKeyCollision", err)
			}
			if err := db.DeleteItemWith(td, attackerKey(), pebble.DeleteOptions{}); !errors.Is(err, storage.ErrKeyCollision) {
				t.Fatalf("DeleteItemWith(attacker) err = %v, want ErrKeyCollision", err)
			}
			if err := db.BatchWriteItem(td, []pebble.BatchOp{{Op: pebble.BatchOpPut, Item: attackerItem}}); !errors.Is(err, storage.ErrKeyCollision) {
				t.Fatalf("BatchWriteItem(put attacker) err = %v, want ErrKeyCollision", err)
			}
			if err := db.BatchWriteItem(td, []pebble.BatchOp{{Op: pebble.BatchOpDelete, Key: attackerKey()}}); !errors.Is(err, storage.ErrKeyCollision) {
				t.Fatalf("BatchWriteItem(delete attacker) err = %v, want ErrKeyCollision", err)
			}
			_, err := db.AtomicUpdate(td, attackerKey(), pebble.AtomicOptions{Actions: []pebble.AtomicAction{{
				Kind: pebble.AtomicActionSet, Attribute: "data", Value: sAttr("overwritten"),
			}}})
			if !errors.Is(err, storage.ErrKeyCollision) {
				t.Fatalf("AtomicUpdate(attacker) err = %v, want ErrKeyCollision", err)
			}
			requireVictimIntact(t, db, td)
		})
	}
}

func TestCollisionWithinOneBatch(t *testing.T) {
	forceCollisions(t, "victim", "attacker")
	for name, td := range collisionTables() {
		t.Run(name, func(t *testing.T) {
			db := openTestDB(t)
			attackerItem := types.Item{"tenant": sAttr("attacker"), "sk": sAttr("1"), "kind": sAttr("x")}
			err := db.BatchWriteItem(td, []pebble.BatchOp{
				{Op: pebble.BatchOpPut, Item: victimItem()},
				{Op: pebble.BatchOpPut, Item: attackerItem},
			})
			if !errors.Is(err, storage.ErrKeyCollision) {
				t.Fatalf("BatchWriteItem err = %v, want ErrKeyCollision", err)
			}
		})
	}
}

func TestCollisionQueriesKeepOnlyTheirPartition(t *testing.T) {
	forceCollisions(t, "victim", "attacker")
	for name, td := range collisionTables() {
		t.Run(name, func(t *testing.T) {
			db := openTestDB(t)
			if err := db.PutItemWith(td, victimItem(), pebble.PutOptions{}); err != nil {
				t.Fatalf("put victim: %v", err)
			}
			// A different SK gives the attacker its own storage key in the
			// shared bucket.
			own := types.Item{"tenant": sAttr("attacker"), "sk": sAttr("2"), "kind": sAttr("mine")}
			if err := db.PutItemWith(td, own, pebble.PutOptions{}); err != nil {
				t.Fatalf("put attacker: %v", err)
			}
			got, err := db.QueryByPK(td.Name, td.KeySchema, sAttr("attacker"), 0)
			if err != nil {
				t.Fatalf("QueryByPK: %v", err)
			}
			if len(got) != 1 || got[0]["tenant"].S != "attacker" {
				t.Fatalf("QueryByPK(attacker) = %+v, want only the attacker item", got)
			}
			got, err = db.QueryByPKRange(td.Name, td.KeySchema, sAttr("attacker"), sAttr("0"), sAttr("9"), 0)
			if err != nil {
				t.Fatalf("QueryByPKRange: %v", err)
			}
			if len(got) != 1 || got[0]["tenant"].S != "attacker" {
				t.Fatalf("QueryByPKRange(attacker) = %+v, want only the attacker item", got)
			}
			got, err = db.QueryByPK(td.Name, td.KeySchema, sAttr("victim"), 1)
			if err != nil {
				t.Fatalf("QueryByPK victim: %v", err)
			}
			if len(got) != 1 || got[0]["tenant"].S != "victim" {
				t.Fatalf("QueryByPK(victim, limit 1) = %+v", got)
			}
		})
	}
}

func TestCollisionGSIQueryKeepsOnlyItsPartition(t *testing.T) {
	forceCollisions(t, "login", "logout")
	td := collisionTables()["indexed"]
	db := openTestDB(t)
	for _, it := range []types.Item{
		{"tenant": sAttr("a"), "sk": sAttr("1"), "kind": sAttr("login")},
		{"tenant": sAttr("b"), "sk": sAttr("2"), "kind": sAttr("logout")},
	} {
		if err := db.PutItemWith(td, it, pebble.PutOptions{}); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	got, err := db.QueryByGSI(td, "by_kind", sAttr("login"), pebble.QueryOptions{})
	if err != nil {
		t.Fatalf("QueryByGSI: %v", err)
	}
	if len(got) != 1 || got[0]["kind"].S != "login" {
		t.Fatalf("QueryByGSI(login) = %+v, want only the login item", got)
	}
}

func TestCollisionLSIQueryKeepsOnlyItsPartition(t *testing.T) {
	forceCollisions(t, "victim", "attacker")
	td := types.TableDescriptor{
		Name:      "local",
		KeySchema: types.KeySchema{PK: "tenant", SK: "sk"},
		LSIs:      []types.LSIDescriptor{{Name: "by_kind", SK: "kind"}},
	}
	db := openTestDB(t)
	for _, it := range []types.Item{
		{"tenant": sAttr("victim"), "sk": sAttr("1"), "kind": sAttr("k1")},
		{"tenant": sAttr("attacker"), "sk": sAttr("2"), "kind": sAttr("k2")},
	} {
		if err := db.PutItemWith(td, it, pebble.PutOptions{}); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	got, err := db.QueryByLSI(td, "by_kind", sAttr("attacker"), pebble.QueryOptions{})
	if err != nil {
		t.Fatalf("QueryByLSI: %v", err)
	}
	if len(got) != 1 || got[0]["tenant"].S != "attacker" {
		t.Fatalf("QueryByLSI(attacker) = %+v, want only the attacker item", got)
	}
}
